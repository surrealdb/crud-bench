//! Predicates that restrict which rows a KNN query may return.
//!
//! Filtered KNN is the shape most production vector search actually has —
//! "nearest neighbours *among this tenant's documents*" — and it is where
//! engines diverge most, because the strategies they reach for degrade in
//! completely different ways. A pre-filter narrows the candidate set and then
//! searches it exactly, so it stays accurate and gets slower as the predicate
//! widens. A post-filter searches the index for `k` and then discards the
//! non-matching hits, so it stays fast and returns *fewer than k* rows as the
//! predicate narrows. A filtered traversal walks the graph while skipping
//! non-matching nodes, so it degrades somewhere between the two. A latency
//! number cannot tell those apart; recall measured against a filter-aware
//! answer key can, which is why the predicate has to be something this harness
//! understands rather than an opaque per-dialect string.
//!
//! That is the constraint the grammar here is built around. A filter must be:
//!
//! 1. **Evaluable in-process**, against the [`BenchValue`] rows the corpus
//!    generator reproduces, so exact top-k *among matching rows* can be
//!    computed without asking any engine.
//! 2. **Renderable per dialect**, so every engine is asked the same question.
//!
//! [`Scan::condition`](crate::Scan) already carries raw per-dialect SQL, and it
//! satisfies (2) alone. It cannot satisfy (1): the harness would have no way to
//! know which rows the fragment selects, so there would be no answer key and
//! the filtered legs would report latency against an unknown accuracy — the
//! exact gap the recall work exists to close.

//!
//! Predicates compose: a filter is either one comparison, or `and` / `or` /
//! `not` over further predicates, nested to any depth. Each composite is
//! rendered fully parenthesised in every dialect, so no engine's operator
//! precedence decides which rows it selects.

use crate::dialect::Dialect;
use crate::value::BenchValue;
use crate::valueprovider::{ColumnType, Columns, ValueProvider};
use anyhow::{Result, bail};
use chrono::{DateTime, Datelike, Utc};
use rust_decimal::Decimal;
use serde::de::{self, Deserializer};
use serde::ser::{SerializeMap, Serializer};
use serde::{Deserialize, Serialize};
use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::fmt::Write as _;

/// Characters permitted in a text literal.
///
/// Every engine here quotes strings differently — SurrealQL escapes with
/// backslashes, ANSI SQL doubles the quote, RediSearch escapes inside a tag
/// with backslashes and additionally treats a long list of punctuation as
/// syntax. Rendering one literal three correct ways is a bug waiting to
/// happen, and a filter predicate is not the place to discover it: a
/// mis-escaped literal does not fail loudly, it silently selects a different
/// set of rows in one engine than in another, and the recall gap that follows
/// looks exactly like an index quality difference.
///
/// Restricting the charset side-steps all of it. The categorical columns a
/// filter is worth pointing at — `string_enum` labels, status names, region
/// codes — live comfortably inside it.
fn is_safe_literal_char(c: char) -> bool {
	c.is_ascii_alphanumeric() || matches!(c, ' ' | '_' | '-' | '.' | '/' | '+' | ':' | '@')
}

/// The most significant digits a decimal filter value, or a decimal column it
/// tests, may carry.
///
/// RediSearch holds every NUMERIC attribute as an f64. Two distinct decimals
/// of at most 15 significant digits always map to two distinct doubles, in the
/// same order, so up to here an f64 comparison agrees with an exact one; past
/// it, a row next to the literal can round onto it and change sides.
const MAX_DECIMAL_DIGITS: u32 = 15;

/// The most digits after the point a decimal filter value, or a decimal column
/// it tests, may carry. PostgreSQL declares the column `NUMERIC(38, 10)`, which
/// rounds anything finer on the way in, so the stored row would no longer be
/// the one the harness compares.
const MAX_DECIMAL_SCALE: u32 = 10;

/// The key the `toml` crate hands serde for a native TOML datetime, so an
/// unquoted `value = 2024-01-01T00:00:00Z` reads as a datetime literal.
const TOML_DATETIME_KEY: &str = "$__toml_private_datetime";

/// A datetime literal: `{ datetime = "2024-01-01T00:00:00Z" }`, or an unquoted
/// TOML datetime.
///
/// Tagged rather than inferred from the column, so a renderer knows the type
/// from the literal alone: SurrealQL would compare a bare string against a
/// datetime column as a string, and select different rows.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct DatetimeLiteral(String);

impl<'de> Deserialize<'de> for DatetimeLiteral {
	fn deserialize<D: Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
		let map = BTreeMap::<String, String>::deserialize(d)?;
		let mut entries = map.into_iter();
		match (entries.next(), entries.next()) {
			(Some((key, text)), None) if key == "datetime" || key == TOML_DATETIME_KEY => {
				Ok(Self(text))
			}
			_ => Err(de::Error::custom("expected { datetime = \"<RFC 3339>\" }")),
		}
	}
}

impl Serialize for DatetimeLiteral {
	fn serialize<S: Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
		let mut map = s.serialize_map(Some(1))?;
		map.serialize_entry("datetime", &self.0)?;
		map.end()
	}
}

/// A decimal literal: `{ decimal = "12.5" }`. Quoted, because a TOML number is
/// an f64 before it is anything else, and `0.1` as an f64 is not `0.1`.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub(crate) struct DecimalLiteral {
	decimal: String,
}

/// One side of a comparison: a literal drawn from the benchmark TOML.
///
/// Untagged, so the config writes `2`, `1.5`, `true` or `"published"` directly
/// rather than tagging the type. Variant order is load-bearing — `Int` has to
/// precede `Float`, or a whole number would deserialise into a float and
/// compare against an integer column through an unnecessary cast. Datetimes and
/// decimals are the exception: each is a one-key table naming its type.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
#[serde(untagged)]
pub(crate) enum FilterScalar {
	Bool(bool),
	Int(i64),
	Float(f64),
	Text(String),
	Datetime(DatetimeLiteral),
	Decimal(DecimalLiteral),
}

impl FilterScalar {
	/// Whether this literal is a plain number, the kind an integer or float
	/// column compares against.
	fn is_numeric(&self) -> bool {
		matches!(self, FilterScalar::Int(_) | FilterScalar::Float(_))
	}

	/// As an f64, for comparisons that cannot stay in integer arithmetic.
	fn as_f64(&self) -> Option<f64> {
		match self {
			FilterScalar::Int(i) => Some(*i as f64),
			FilterScalar::Float(f) => Some(*f),
			_ => None,
		}
	}

	/// The instant a datetime literal names, in UTC.
	fn datetime(&self) -> Option<DateTime<Utc>> {
		match self {
			FilterScalar::Datetime(DatetimeLiteral(text)) => {
				DateTime::parse_from_rfc3339(text).ok().map(|dt| dt.with_timezone(&Utc))
			}
			_ => None,
		}
	}

	/// The value a decimal literal names.
	fn decimal(&self) -> Option<Decimal> {
		match self {
			FilterScalar::Decimal(DecimalLiteral {
				decimal,
			}) => Decimal::from_str_exact(decimal).ok(),
			_ => None,
		}
	}

	/// Short description of the literal's type, for error messages.
	fn type_name(&self) -> &'static str {
		match self {
			FilterScalar::Bool(_) => "a boolean",
			FilterScalar::Int(_) | FilterScalar::Float(_) => "a number",
			FilterScalar::Text(_) => "a string",
			FilterScalar::Datetime(_) => "a datetime",
			FilterScalar::Decimal(_) => "a decimal",
		}
	}

	/// Canonical rendering, used for the ground-truth cache fingerprint. It
	/// only has to be injective, not pretty.
	fn fingerprint(&self) -> String {
		match self {
			FilterScalar::Bool(b) => format!("b:{b}"),
			FilterScalar::Int(i) => format!("i:{i}"),
			// `{:?}` on f64 round-trips, where `{}` can collapse distinct
			// values to the same text.
			FilterScalar::Float(f) => format!("f:{f:?}"),
			FilterScalar::Text(t) => format!("t:{t}"),
			// The instant and the value, not the text, so two spellings of one
			// share a key.
			FilterScalar::Datetime(DatetimeLiteral(text)) => match self.datetime() {
				Some(dt) => format!("dt:{}", dt.timestamp()),
				None => format!("dt?:{text}"),
			},
			FilterScalar::Decimal(DecimalLiteral {
				decimal,
			}) => match self.decimal() {
				Some(d) => format!("dec:{}", d.normalize()),
				None => format!("dec?:{decimal}"),
			},
		}
	}

	/// Reject anything the renderers cannot express identically across
	/// dialects.
	fn validate(&self) -> Result<()> {
		match self {
			FilterScalar::Text(t) => {
				if t.is_empty() {
					bail!("a text filter value must not be empty");
				}
				if let Some(bad) = t.chars().find(|c| !is_safe_literal_char(*c)) {
					bail!(
						"text filter value {t:?} contains {bad:?}, which the per-dialect \
						 renderers cannot quote identically; use letters, digits, space or \
						 any of `_-./+:@`"
					);
				}
				Ok(())
			}
			FilterScalar::Float(f) => {
				if f.is_finite() {
					Ok(())
				} else {
					bail!("a numeric filter value must be finite, got {f}")
				}
			}
			FilterScalar::Datetime(DatetimeLiteral(text)) => {
				let Ok(dt) = DateTime::parse_from_rfc3339(text) else {
					bail!(
						"datetime filter value {text:?} is not RFC 3339 with an offset, e.g. \
						 \"2024-01-01T00:00:00Z\""
					);
				};
				// Generated datetimes are whole seconds, and RediSearch holds the
				// column as whole epoch seconds, so a fraction would be truncated
				// there and kept everywhere else.
				if dt.timestamp_subsec_nanos() != 0 {
					bail!("datetime filter value {text:?} must be a whole second");
				}
				// Engines are sent the UTC time. PostgreSQL has no year 0 and reads
				// no five-digit year, and an offset can carry a time written in
				// year 9999 or year 1 across that bound.
				let year = dt.with_timezone(&Utc).year();
				if !(1..=9999).contains(&year) {
					bail!(
						"datetime filter value {text:?} is in UTC year {year}; it must be in \
						 years 1 to 9999"
					);
				}
				Ok(())
			}
			FilterScalar::Decimal(DecimalLiteral {
				decimal,
			}) => {
				// Exact, so that a literal past 28 places is refused rather than
				// rounded into a value it does not name, then checked.
				let d = match Decimal::from_str_exact(decimal) {
					Ok(d) => d,
					Err(e) => bail!(
						"decimal filter value {decimal:?} is not a decimal number held exactly \
						 ({e}), e.g. \"12.5\""
					),
				};
				let (digits, scale) = crate::valueprovider::decimal_shape(&d);
				if digits > MAX_DECIMAL_DIGITS || scale > MAX_DECIMAL_SCALE {
					bail!(
						"decimal filter value {decimal:?} has {digits} significant digits and \
						 {scale} after the point; every engine compares it exactly only up to \
						 {MAX_DECIMAL_DIGITS} and {MAX_DECIMAL_SCALE}"
					);
				}
				Ok(())
			}
			FilterScalar::Bool(_) | FilterScalar::Int(_) => Ok(()),
		}
	}

	/// SQL / SurrealQL literal. Safe to inline because [`Self::validate`] has
	/// already restricted text to a charset that needs no escaping, and typed
	/// literals are rendered from their parsed value, not their text.
	fn to_sql_literal<D: Dialect>(&self) -> String {
		match self {
			FilterScalar::Bool(b) => b.to_string(),
			FilterScalar::Int(i) => i.to_string(),
			// Always render a decimal point, so a whole float stays a float
			// literal rather than becoming an integer the engine may type
			// differently.
			FilterScalar::Float(f) => format!("{f:?}"),
			FilterScalar::Text(t) => format!("'{t}'"),
			FilterScalar::Datetime(_) => match self.datetime() {
				Some(dt) => D::datetime_literal(&dt),
				None => unreachable!("validate parses every datetime literal"),
			},
			FilterScalar::Decimal(_) => match self.decimal() {
				Some(d) => D::decimal_literal(&d),
				None => unreachable!("validate parses every decimal literal"),
			},
		}
	}

	/// RediSearch tag literal: everything outside `[A-Za-z0-9_]` is escaped,
	/// which covers the whole permitted charset without having to track
	/// RediSearch's exact punctuation list.
	fn to_redis_tag(&self) -> Result<String> {
		let raw = match self {
			FilterScalar::Bool(b) => b.to_string(),
			FilterScalar::Text(t) => t.clone(),
			other => bail!("redis: {other:?} is not a tag filter value"),
		};
		let mut out = String::with_capacity(raw.len());
		for c in raw.chars() {
			if !(c.is_ascii_alphanumeric() || c == '_') {
				out.push('\\');
			}
			out.push(c);
		}
		Ok(out)
	}

	/// RediSearch numeric literal for a `@field:[min max]` range, in the
	/// encoding the `vec:{key}` mirror stores the column in (see
	/// [`redis_numeric_cell`]).
	fn to_redis_number(&self) -> Result<String> {
		match self {
			FilterScalar::Int(i) => Ok(i.to_string()),
			FilterScalar::Float(f) => Ok(format!("{f}")),
			FilterScalar::Datetime(_) => match self.datetime() {
				Some(dt) => Ok(dt.timestamp().to_string()),
				None => bail!("redis: unparsed datetime filter value {self:?}"),
			},
			FilterScalar::Decimal(_) => match self.decimal() {
				Some(d) => Ok(d.to_string()),
				None => bail!("redis: unparsed decimal filter value {self:?}"),
			},
			other => bail!("redis: {other:?} is not a numeric filter value"),
		}
	}
}

/// Comparison applied between a column and a literal.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub(crate) enum FilterOp {
	Eq,
	Ne,
	Lt,
	Lte,
	Gt,
	Gte,
	/// Membership in a list — the natural way to dial selectivity on a
	/// categorical column, where each additional label adds its own share.
	In,
	/// Great-circle (Haversine) distance from a reference `(lon, lat)` point is
	/// strictly less than `radius_m` metres (`value = [lon, lat, radius_m]`).
	#[serde(rename = "within_m")]
	WithinMeters,
	/// A full-text match of one term in a text column: the column holds the
	/// term as a whole word, whatever its case. Engines answer it through a
	/// full-text index on the column, which the scan builds; the answer key
	/// tests the generated text for the word.
	Matches,
}

impl FilterOp {
	/// Whether the operator orders its operands, and so needs an ordered type.
	fn is_ordering(self) -> bool {
		matches!(self, FilterOp::Lt | FilterOp::Lte | FilterOp::Gt | FilterOp::Gte)
	}

	/// SQL / SurrealQL spelling. `IN` and `within_m` are handled by the caller
	/// because their right-hand sides are formatted per dialect.
	fn to_sql(self) -> &'static str {
		match self {
			FilterOp::Eq => "=",
			FilterOp::Ne => "!=",
			FilterOp::Lt => "<",
			FilterOp::Lte => "<=",
			FilterOp::Gt => ">",
			FilterOp::Gte => ">=",
			FilterOp::In => "IN",
			FilterOp::WithinMeters => "within_m",
			FilterOp::Matches => "@@",
		}
	}

	/// The config spelling, for error messages.
	fn name(self) -> String {
		format!("{self:?}").to_lowercase()
	}
}

/// The right-hand side: one literal, or a list for [`FilterOp::In`].
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
#[serde(untagged)]
pub(crate) enum FilterValue {
	One(FilterScalar),
	Many(Vec<FilterScalar>),
}

impl FilterValue {
	/// The literals, however many there are, so callers that treat both forms
	/// alike do not have to match.
	fn scalars(&self) -> &[FilterScalar] {
		match self {
			FilterValue::One(v) => std::slice::from_ref(v),
			FilterValue::Many(v) => v.as_slice(),
		}
	}
}

/// How a filter column is declared in a RediSearch index.
///
/// RediSearch has no general scalar type: a column is `NUMERIC` (queried with a
/// range), `TAG` (queried by exact label), or `GEO` (queried by radius). The
/// choice is fixed at `FT.CREATE` time, before any scan runs, so it is derived
/// from the schema's column type rather than from the predicate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FilterFieldKind {
	Numeric,
	Tag,
	Geo,
}

/// The scalar type of a filter column, for engines that must declare it
/// before an index on the column can serve a pre-filter.
///
/// SurrealDB's KNN pre-filter only turns a b-tree index into an allow-list
/// when the column's declared type excludes arrays: on a schemaless table an
/// array value fans out to one index entry per element, so the index could
/// admit rows the predicate rejects, and the planner rightly declines.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FilterColumnType {
	Int,
	Float,
	String,
	Bool,
	Datetime,
	Decimal,
	Point,
}

impl FilterColumnType {
	/// The filter type of a schema column, when a filter may test it.
	///
	/// Only the types every engine can store, index and compare identically.
	fn of(column: &ColumnType) -> Option<Self> {
		Some(match column {
			ColumnType::Integer => Self::Int,
			ColumnType::Float => Self::Float,
			ColumnType::String => Self::String,
			ColumnType::Bool => Self::Bool,
			ColumnType::DateTime => Self::Datetime,
			ColumnType::Decimal => Self::Decimal,
			ColumnType::Point => Self::Point,
			_ => return None,
		})
	}

	/// How RediSearch declares the column: datetimes as epoch seconds and
	/// decimals as their value, both NUMERIC, and points as GEO.
	fn kind(self) -> FilterFieldKind {
		match self {
			Self::Int | Self::Float | Self::Datetime | Self::Decimal => FilterFieldKind::Numeric,
			Self::String | Self::Bool => FilterFieldKind::Tag,
			Self::Point => FilterFieldKind::Geo,
		}
	}

	/// Whether the type has an order, and so admits `lt` / `gt` and friends.
	fn is_ordered(self) -> bool {
		self.kind() == FilterFieldKind::Numeric
	}

	/// Whether `value` is a literal of this column's type. Comparing across
	/// types is a constant in-process and a coercion, an error or a constant in
	/// each engine, which are different wrong answers.
	fn accepts(self, value: &FilterScalar) -> bool {
		match self {
			// `within_m` takes `[lon, lat, radius_m]`.
			Self::Int | Self::Float | Self::Point => value.is_numeric(),
			Self::String => matches!(value, FilterScalar::Text(_)),
			Self::Bool => matches!(value, FilterScalar::Bool(_)),
			Self::Datetime => matches!(value, FilterScalar::Datetime(_)),
			Self::Decimal => matches!(value, FilterScalar::Decimal(_)),
		}
	}

	/// How a literal of this type is written, for error messages.
	fn example(self) -> &'static str {
		match self {
			Self::Int | Self::Float => "a number, e.g. value = 50",
			Self::String => "a string, e.g. value = \"published\"",
			Self::Bool => "a boolean, e.g. value = true",
			Self::Datetime => "a datetime, e.g. value = { datetime = \"2024-01-01T00:00:00Z\" }",
			Self::Decimal => "a decimal, e.g. value = { decimal = \"12.5\" }",
			Self::Point => "numbers, e.g. value = [2.3522, 48.8566, 50000] with `within_m`",
		}
	}
}

/// A filter column, resolved against the schema.
///
/// Engines that index filter columns separately from the primary record —
/// Redis dual-writes them into the `vec:{key}` HASH the vector index is built
/// over — need the full set before the first row is written, which is well
/// before any scan is configured. This is how that set reaches them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct FilterField {
	pub(crate) name: String,
	pub(crate) kind: FilterFieldKind,
}

/// One comparison between a column and a literal: the leaf of a predicate.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub(crate) struct Comparison {
	/// Column the comparison tests.
	pub(crate) field: String,
	pub(crate) op: FilterOp,
	pub(crate) value: FilterValue,
}

impl Comparison {
	/// Stable digest, unchanged from when a filter was always one comparison,
	/// so answer keys cached then still hit.
	fn fingerprint(&self) -> String {
		let values = self
			.value
			.scalars()
			.iter()
			.map(FilterScalar::fingerprint)
			.collect::<Vec<_>>()
			.join(",");
		format!("{}\u{1e}{:?}\u{1e}[{values}]", self.field, self.op)
	}

	/// Check the comparison against the schema, and against what the
	/// renderers can express. `nested` is set inside `and` / `or` / `not`.
	fn validate(&self, name: &str, vp: &ValueProvider, nested: bool) -> Result<()> {
		if self.field.trim().is_empty() {
			bail!("vector filter `{name}`: `field` must be non-empty");
		}
		let columns = vp.columns();
		let Some((_, column)) = columns.0.iter().find(|(n, _)| n == &self.field) else {
			bail!(
				"vector filter `{name}`: field `{}` is not a column in the value template",
				self.field
			);
		};
		let Some(ty) = FilterColumnType::of(column) else {
			bail!(
				"vector filter `{name}`: field `{}` is a {column:?} column; filters are supported \
				 on integer, float, string, boolean, datetime, decimal and point columns",
				self.field
			);
		};
		let values = self.value.scalars();
		if values.is_empty() {
			bail!("vector filter `{name}`: the value list must not be empty");
		}
		for v in values {
			v.validate().map_err(|e| anyhow::anyhow!("vector filter `{name}`: {e}"))?;
		}
		if (ty == FilterColumnType::Point) != (self.op == FilterOp::WithinMeters) {
			bail!(
				"vector filter `{name}`: `within_m` requires a point column and a point column \
				 requires `within_m`"
			);
		}
		match self.op {
			FilterOp::In => {
				if matches!(self.value, FilterValue::One(_)) {
					bail!("vector filter `{name}`: `in` takes a list, e.g. value = [0, 1]");
				}
			}
			FilterOp::WithinMeters => {
				if !matches!(&self.value, FilterValue::Many(v) if v.len() == 3) {
					bail!(
						"vector filter `{name}`: `within_m` takes `[lon, lat, radius_m]`, e.g. \
						 value = [2.3522, 48.8566, 50000]"
					);
				}
				for v in values {
					if !v.is_numeric() {
						bail!(
							"vector filter `{name}`: `within_m` takes numeric `[lon, lat, radius_m]`"
						);
					}
				}
				let lon = values[0].as_f64().expect("numeric");
				let lat = values[1].as_f64().expect("numeric");
				let radius_m = values[2].as_f64().expect("numeric");
				if !(-180.0..=180.0).contains(&lon) || !(-90.0..=90.0).contains(&lat) {
					bail!(
						"vector filter `{name}`: `within_m` coordinates ({lon}, {lat}) out of range \
						 (lon in -180..=180, lat in -90..=90)"
					);
				}
				if radius_m <= 0.0 {
					bail!(
						"vector filter `{name}`: `within_m` radius must be positive, got {radius_m}"
					);
				}
			}
			FilterOp::Matches => {
				// SurrealDB answers `@@` through the full-text index, which its
				// planner drives from a top-level conjunct; under `or` or `not`
				// there is no telling it selects the rows the harness does.
				if nested {
					bail!(
						"vector filter `{name}`: `matches` cannot be combined with `and`, `or` or \
						 `not`; give it a filter of its own"
					);
				}
				let term = match &self.value {
					FilterValue::One(FilterScalar::Text(term)) => term,
					_ => bail!(
						"vector filter `{name}`: `matches` takes one word, e.g. value = \"quorlat\""
					),
				};
				if ty != FilterColumnType::String
					|| term.is_empty()
					|| !term.chars().all(|c| c.is_ascii_alphanumeric())
				{
					bail!(
						"vector filter `{name}`: `matches` takes one word of letters and digits, \
						 over a string column"
					);
				}
			}
			op => {
				if matches!(self.value, FilterValue::Many(_)) {
					let hint = if op.is_ordering() {
						""
					} else {
						"; use `in` for a list"
					};
					bail!(
						"vector filter `{name}`: `{}` takes a single value, not a list{hint}",
						op.name()
					);
				}
				if op.is_ordering() && !ty.is_ordered() {
					bail!(
						"vector filter `{name}`: `{}` orders its operands, which a {} column \
						 cannot",
						op.name(),
						format!("{ty:?}").to_lowercase()
					);
				}
			}
		}
		for v in values {
			if !ty.accepts(v) {
				bail!(
					"vector filter `{name}`: field `{}` is a {} column, but the value {v:?} is {}; \
					 write {}",
					self.field,
					format!("{ty:?}").to_lowercase(),
					v.type_name(),
					ty.example()
				);
			}
		}
		// A decimal column has to hold values each engine stores, and RediSearch
		// compares, exactly — see the two limits.
		if ty == FilterColumnType::Decimal {
			match vp.decimal_shape(&self.field) {
				Some((digits, scale))
					if digits <= MAX_DECIMAL_DIGITS && scale <= MAX_DECIMAL_SCALE => {}
				shape => bail!(
					"vector filter `{name}`: decimal column `{}` can generate values {}, which not \
					 every engine stores and compares exactly; filter on a `decimal` column, or a \
					 `decimal_enum` of at most {MAX_DECIMAL_DIGITS} significant digits and \
					 {MAX_DECIMAL_SCALE} after the point",
					self.field,
					match shape {
						Some((d, s)) =>
							format!("of {d} significant digits and {s} after the point"),
						None =>
							"of any precision (a `decimal:` range draws through f64)".to_string(),
					}
				),
			}
		}
		Ok(())
	}

	/// The declared scalar type of this comparison's column, when it has one
	/// a filter may use (see [`Self::validate`]).
	pub(crate) fn column_type(&self, columns: &Columns) -> Option<FilterColumnType> {
		columns.0.iter().find(|(n, _)| n == &self.field).and_then(|(_, t)| FilterColumnType::of(t))
	}

	/// The Redis field kind this comparison's column maps to. Only meaningful
	/// after [`Self::validate`] has accepted the column.
	pub(crate) fn field_kind(&self, columns: &Columns) -> Option<FilterFieldKind> {
		self.column_type(columns).map(FilterColumnType::kind)
	}

	/// Whether a generated row satisfies the comparison.
	fn matches(&self, name: &str, row: &BenchValue) -> Result<bool> {
		let Some(cell) = row.get_field(&self.field) else {
			bail!("vector filter `{name}`: row has no field `{}`", self.field);
		};
		let values = self.value.scalars();
		Ok(match self.op {
			FilterOp::Matches => match (cell, &values[0]) {
				(BenchValue::String(text), FilterScalar::Text(term)) => {
					text.split_whitespace().any(|word| word.eq_ignore_ascii_case(term))
				}
				_ => false,
			},
			FilterOp::Eq => equals(cell, &values[0]),
			FilterOp::Ne => !equals(cell, &values[0]),
			FilterOp::In => values.iter().any(|v| equals(cell, v)),
			FilterOp::WithinMeters => match cell {
				BenchValue::Point(lon, lat) => {
					let ref_lon = values[0].as_f64().expect("validated");
					let ref_lat = values[1].as_f64().expect("validated");
					let radius_m = values[2].as_f64().expect("validated");
					haversine_distance_m(*lon, *lat, ref_lon, ref_lat) < radius_m
				}
				_ => false,
			},
			op => match compare(cell, &values[0]) {
				// A row whose cell is not comparable with the literal cannot
				// satisfy an ordering predicate. `validate` has already ruled
				// out a type mismatch coming from the config, so this is the
				// residual case of a NULL-ish cell.
				None => false,
				Some(ord) => match op {
					FilterOp::Lt => ord == Ordering::Less,
					FilterOp::Lte => ord != Ordering::Greater,
					FilterOp::Gt => ord == Ordering::Greater,
					FilterOp::Gte => ord != Ordering::Less,
					_ => unreachable!("eq/ne/in/within_m handled above"),
				},
			},
		})
	}

	/// Render as a SQL / SurrealQL boolean expression, with identifiers escaped
	/// and typed literals written by the caller's dialect.
	///
	/// The two dialects agree on scalar operators; they differ in how an `IN`
	/// list is bracketed and how a geodesic radius predicate (`within_m`) is
	/// expressed, which [`ListSyntax`] carries.
	fn to_sql<D: Dialect>(&self, list: ListSyntax) -> String {
		let field = D::escape_field(self.field.clone());
		match self.op {
			FilterOp::In => {
				let items = self
					.value
					.scalars()
					.iter()
					.map(FilterScalar::to_sql_literal::<D>)
					.collect::<Vec<_>>()
					.join(", ");
				let (open, close) = list.brackets();
				format!("{field} IN {open}{items}{close}")
			}
			FilterOp::WithinMeters => {
				let values = self.value.scalars();
				let lon = values[0].to_sql_literal::<D>();
				let lat = values[1].to_sql_literal::<D>();
				let radius_m = values[2].to_sql_literal::<D>();
				match list {
					ListSyntax::Brackets => {
						format!("geo::distance({field}, ({lon}, {lat})) < {radius_m}")
					}
					ListSyntax::Parens => {
						let lon_f = values[0].as_f64().expect("validated");
						let lat_f = values[1].as_f64().expect("validated");
						let rad_f = values[2].as_f64().expect("validated");
						postgres_within_meters_sql(&field, lon_f, lat_f, rad_f)
					}
				}
			}
			FilterOp::Matches => {
				D::full_text_match(field, self.value.scalars()[0].to_sql_literal::<D>())
			}
			op => {
				format!("{field} {} {}", op.to_sql(), self.value.scalars()[0].to_sql_literal::<D>())
			}
		}
	}

	fn to_redis(&self, kind: FilterFieldKind) -> Result<String> {
		// A text column is mirrored as a tag, which matches the whole value, not a word in it.
		if self.op == FilterOp::Matches {
			bail!(crate::benchmark::NOT_SUPPORTED_ERROR);
		}
		let field = redis_field_name(&self.field);
		let values = self.value.scalars();
		Ok(match kind {
			FilterFieldKind::Tag => match self.op {
				FilterOp::Eq => format!("@{field}:{{{}}}", values[0].to_redis_tag()?),
				FilterOp::Ne => format!("-@{field}:{{{}}}", values[0].to_redis_tag()?),
				FilterOp::In => {
					// RediSearch unions tags inside one brace group with `|`.
					let items = values
						.iter()
						.map(FilterScalar::to_redis_tag)
						.collect::<Result<Vec<_>>>()?
						.join("|");
					format!("@{field}:{{{items}}}")
				}
				op => bail!("redis: `{}` is not supported on a TAG field", op.to_sql()),
			},
			FilterFieldKind::Numeric => {
				let v = values[0].to_redis_number();
				match self.op {
					FilterOp::Eq => {
						let v = v?;
						format!("@{field}:[{v} {v}]")
					}
					FilterOp::Ne => {
						let v = v?;
						format!("-@{field}:[{v} {v}]")
					}
					// `(` marks an exclusive bound in a RediSearch range.
					FilterOp::Lt => format!("@{field}:[-inf ({}]", v?),
					FilterOp::Lte => format!("@{field}:[-inf {}]", v?),
					FilterOp::Gt => format!("@{field}:[({} +inf]", v?),
					FilterOp::Gte => format!("@{field}:[{} +inf]", v?),
					FilterOp::In => {
						let mut out = String::from("(");
						for (i, value) in values.iter().enumerate() {
							if i > 0 {
								out.push_str(" | ");
							}
							let n = value.to_redis_number()?;
							let _ = write!(out, "@{field}:[{n} {n}]");
						}
						out.push(')');
						out
					}
					FilterOp::WithinMeters => {
						bail!("redis: `within_m` is not supported on a NUMERIC field")
					}
					FilterOp::Matches => bail!(crate::benchmark::NOT_SUPPORTED_ERROR),
				}
			}
			FilterFieldKind::Geo => match self.op {
				FilterOp::WithinMeters => {
					let lon = values[0].to_redis_number()?;
					let lat = values[1].to_redis_number()?;
					let radius_m = values[2].to_redis_number()?;
					format!("@{field}:[{lon} {lat} {radius_m} m]")
				}
				op => bail!("redis: `{}` is not supported on a GEO field", op.to_sql()),
			},
		})
	}
}

/// A boolean combination of comparisons.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Predicate {
	Cmp(Comparison),
	/// Every child holds.
	And(Vec<Predicate>),
	/// At least one child holds.
	Or(Vec<Predicate>),
	Not(Box<Predicate>),
}

impl Predicate {
	/// Every comparison in the tree, depth first.
	fn comparisons<'a>(&'a self, out: &mut Vec<&'a Comparison>) {
		match self {
			Predicate::Cmp(c) => out.push(c),
			Predicate::And(children) | Predicate::Or(children) => {
				children.iter().for_each(|c| c.comparisons(out))
			}
			Predicate::Not(child) => child.comparisons(out),
		}
	}

	/// A leaf keeps the digest it always had; a composite is tagged by its
	/// connective, with separators no column name contains, so `and[a,b]`,
	/// `or[a,b]` and `and[a,or[b]]` all differ.
	fn fingerprint(&self) -> String {
		let join = |children: &[Predicate]| {
			children.iter().map(Predicate::fingerprint).collect::<Vec<_>>().join("\u{1d}")
		};
		match self {
			Predicate::Cmp(c) => c.fingerprint(),
			Predicate::And(children) => format!("\u{1c}and[{}]", join(children)),
			Predicate::Or(children) => format!("\u{1c}or[{}]", join(children)),
			Predicate::Not(child) => format!("\u{1c}not[{}]", child.fingerprint()),
		}
	}

	fn validate(&self, name: &str, vp: &ValueProvider, nested: bool) -> Result<()> {
		match self {
			Predicate::Cmp(c) => c.validate(name, vp, nested),
			Predicate::And(children) | Predicate::Or(children) => {
				if children.is_empty() {
					bail!("vector filter `{name}`: `and` and `or` need at least one predicate");
				}
				children.iter().try_for_each(|c| c.validate(name, vp, true))
			}
			Predicate::Not(child) => child.validate(name, vp, true),
		}
	}

	fn matches(&self, name: &str, row: &BenchValue) -> Result<bool> {
		Ok(match self {
			Predicate::Cmp(c) => c.matches(name, row)?,
			Predicate::And(children) => {
				for c in children {
					if !c.matches(name, row)? {
						return Ok(false);
					}
				}
				true
			}
			Predicate::Or(children) => {
				for c in children {
					if c.matches(name, row)? {
						return Ok(true);
					}
				}
				false
			}
			Predicate::Not(child) => !child.matches(name, row)?,
		})
	}

	/// A comparison renders bare; every composite renders in parentheses of
	/// its own, so it can be nested, or `AND`-ed after a KNN operator, as is.
	fn to_sql<D: Dialect>(&self, list: ListSyntax) -> String {
		let join = |children: &[Predicate], sep: &str| {
			children.iter().map(|c| c.to_sql::<D>(list)).collect::<Vec<_>>().join(sep)
		};
		match self {
			Predicate::Cmp(c) => c.to_sql::<D>(list),
			Predicate::And(children) => format!("({})", join(children, " AND ")),
			Predicate::Or(children) => format!("({})", join(children, " OR ")),
			Predicate::Not(child) => {
				let inner = match child.as_ref() {
					Predicate::Cmp(c) => format!("({})", c.to_sql::<D>(list)),
					other => other.to_sql::<D>(list),
				};
				format!("({})", D::negate(inner))
			}
		}
	}

	/// RediSearch intersects terms separated by a space, unions them with
	/// `|`, and negates one with a leading `-`. Each composite is
	/// parenthesised, so the binding of space against `|` never comes into it.
	fn to_redis(&self, fields: &[FilterField]) -> Result<String> {
		let join = |children: &[Predicate], sep: &str| -> Result<String> {
			Ok(children.iter().map(|c| c.to_redis(fields)).collect::<Result<Vec<_>>>()?.join(sep))
		};
		Ok(match self {
			Predicate::Cmp(c) => match fields.iter().find(|f| f.name == c.field) {
				Some(field) => c.to_redis(field.kind)?,
				// The column was never mirrored, so filtering on it would
				// quietly match nothing. Skipping is the honest answer.
				None => bail!(crate::benchmark::NOT_SUPPORTED_ERROR),
			},
			Predicate::And(children) => format!("({})", join(children, " ")?),
			Predicate::Or(children) => format!("({})", join(children, " | ")?),
			Predicate::Not(child) => format!("-({})", child.to_redis(fields)?),
		})
	}
}

/// The config form of a predicate: a comparison (`field`, `op`, `value`) or
/// exactly one of `and`, `or`, `not`.
///
/// Every key optional and unknown keys refused, then checked by hand, so a
/// malformed predicate is reported for what it is rather than as "did not
/// match any variant".
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct RawPredicate {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	field: Option<String>,
	#[serde(default, skip_serializing_if = "Option::is_none")]
	op: Option<FilterOp>,
	#[serde(default, skip_serializing_if = "Option::is_none")]
	value: Option<FilterValue>,
	#[serde(default, skip_serializing_if = "Option::is_none")]
	and: Option<Vec<RawPredicate>>,
	#[serde(default, skip_serializing_if = "Option::is_none")]
	or: Option<Vec<RawPredicate>>,
	#[serde(default, skip_serializing_if = "Option::is_none")]
	not: Option<Box<RawPredicate>>,
}

/// The config form of a filter: a named [`RawPredicate`]. The keys are
/// repeated rather than flattened, because serde cannot refuse unknown keys
/// through a flattened struct.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct RawFilter {
	name: String,
	#[serde(default, skip_serializing_if = "Option::is_none")]
	field: Option<String>,
	#[serde(default, skip_serializing_if = "Option::is_none")]
	op: Option<FilterOp>,
	#[serde(default, skip_serializing_if = "Option::is_none")]
	value: Option<FilterValue>,
	#[serde(default, skip_serializing_if = "Option::is_none")]
	and: Option<Vec<RawPredicate>>,
	#[serde(default, skip_serializing_if = "Option::is_none")]
	or: Option<Vec<RawPredicate>>,
	#[serde(default, skip_serializing_if = "Option::is_none")]
	not: Option<Box<RawPredicate>>,
}

impl TryFrom<RawPredicate> for Predicate {
	type Error = String;

	fn try_from(raw: RawPredicate) -> std::result::Result<Self, String> {
		let RawPredicate {
			field,
			op,
			value,
			and,
			or,
			not,
		} = raw;
		let leaf = field.is_some() || op.is_some() || value.is_some();
		let shapes = [leaf, and.is_some(), or.is_some(), not.is_some()];
		if shapes.iter().filter(|s| **s).count() != 1 {
			return Err("a predicate is either a comparison (`field`, `op`, `value`) or exactly \
			            one of `and`, `or`, `not`"
				.to_string());
		}
		let children = |list: Vec<RawPredicate>| {
			list.into_iter().map(Predicate::try_from).collect::<std::result::Result<Vec<_>, _>>()
		};
		Ok(match (field, op, value, and, or, not) {
			(Some(field), Some(op), Some(value), ..) => Predicate::Cmp(Comparison {
				field,
				op,
				value,
			}),
			(_, _, _, Some(list), _, _) => Predicate::And(children(list)?),
			(_, _, _, _, Some(list), _) => Predicate::Or(children(list)?),
			(_, _, _, _, _, Some(child)) => Predicate::Not(Box::new(Predicate::try_from(*child)?)),
			_ => return Err("a comparison needs all of `field`, `op` and `value`".to_string()),
		})
	}
}

impl From<Predicate> for RawPredicate {
	fn from(p: Predicate) -> Self {
		let children = |list: Vec<Predicate>| list.into_iter().map(RawPredicate::from).collect();
		match p {
			Predicate::Cmp(Comparison {
				field,
				op,
				value,
			}) => RawPredicate {
				field: Some(field),
				op: Some(op),
				value: Some(value),
				..Default::default()
			},
			Predicate::And(list) => RawPredicate {
				and: Some(children(list)),
				..Default::default()
			},
			Predicate::Or(list) => RawPredicate {
				or: Some(children(list)),
				..Default::default()
			},
			Predicate::Not(child) => RawPredicate {
				not: Some(Box::new(RawPredicate::from(*child))),
				..Default::default()
			},
		}
	}
}

impl TryFrom<RawFilter> for VectorFilter {
	type Error = String;

	fn try_from(raw: RawFilter) -> std::result::Result<Self, String> {
		let RawFilter {
			name,
			field,
			op,
			value,
			and,
			or,
			not,
		} = raw;
		let predicate = Predicate::try_from(RawPredicate {
			field,
			op,
			value,
			and,
			or,
			not,
		})
		.map_err(|e| format!("vector filter `{name}`: {e}"))?;
		Ok(VectorFilter {
			name,
			predicate,
		})
	}
}

impl From<VectorFilter> for RawFilter {
	fn from(f: VectorFilter) -> Self {
		let RawPredicate {
			field,
			op,
			value,
			and,
			or,
			not,
		} = f.predicate.into();
		RawFilter {
			name: f.name,
			field,
			op,
			value,
			and,
			or,
			not,
		}
	}
}

/// One predicate restricting a KNN scan, named so its leg can be told apart in
/// the results.
///
/// Selectivity is deliberately *not* configured. It is measured: the
/// ground-truth sweep regenerates every row to compute exact top-k anyway, so
/// it counts matches while it is there and reports the share that actually
/// matched. A configured selectivity would be a claim about the data; the
/// measured one is a fact about it, and the two diverge the moment anyone
/// edits the value template.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
#[serde(try_from = "RawFilter", into = "RawFilter")]
pub(crate) struct VectorFilter {
	/// Short label for this predicate, used in leg headings and result rows.
	pub(crate) name: String,
	pub(crate) predicate: Predicate,
}

impl VectorFilter {
	/// Stable digest of the predicate, for the ground-truth cache key. Two
	/// filters selecting different rows must never share one.
	pub(crate) fn fingerprint(&self) -> String {
		// The name is excluded on purpose: renaming a predicate does not change
		// which rows it selects, so it must not invalidate a cached answer key.
		self.predicate.fingerprint()
	}

	/// Every comparison the predicate makes, depth first. A column tested
	/// twice appears twice.
	pub(crate) fn comparisons(&self) -> Vec<&Comparison> {
		let mut out = Vec::new();
		self.predicate.comparisons(&mut out);
		out
	}

	/// Whether the predicate is a full-text match, which needs a full-text
	/// index on its column whether or not `filter_index` is set.
	pub(crate) fn uses_full_text(&self) -> bool {
		self.comparisons().iter().any(|c| c.op == FilterOp::Matches)
	}

	/// Check the predicate against the schema, and against what the renderers
	/// can express.
	///
	/// Called once at startup rather than per row: a filter that cannot be
	/// evaluated should stop the run before an engine is started, not midway
	/// through a ground-truth sweep over a million rows.
	pub(crate) fn validate(&self, vp: &ValueProvider) -> Result<()> {
		if self.name.trim().is_empty() {
			bail!("a vector filter must have a non-empty `name`");
		}
		self.predicate.validate(&self.name, vp, false)
	}

	/// Whether a generated row satisfies the predicate.
	///
	/// This is the definition the answer key is built from, so it is also the
	/// definition every engine is measured against: an engine whose predicate
	/// semantics differ from this one shows up as a recall gap, which is the
	/// intended behaviour rather than a flaw in the measurement.
	pub(crate) fn matches(&self, row: &BenchValue) -> Result<bool> {
		self.predicate.matches(&self.name, row)
	}

	/// Render as a SQL / SurrealQL boolean expression, with identifiers escaped
	/// and typed literals written by the caller's dialect.
	///
	/// The two dialects agree on every comparison operator here; they differ
	/// in how an `IN` list is bracketed, which [`ListSyntax`] carries, and in
	/// the literal and negation syntax, which [`Dialect`] does.
	pub(crate) fn to_sql<D: Dialect>(&self, list: ListSyntax) -> String {
		self.predicate.to_sql::<D>(list)
	}

	/// Render as a RediSearch query expression, over the HASH fields a vector
	/// row's filter columns are mirrored into. A comparison on a column that
	/// is not among `fields` was never mirrored, and is refused as not
	/// supported rather than rendered into a query that matches nothing.
	pub(crate) fn to_redis(&self, fields: &[FilterField]) -> Result<String> {
		self.predicate.to_redis(fields)
	}
}

/// Mean Earth radius in metres (IUGG / GRS80 authalic sphere), matching
/// `geo::Haversine` (used by SurrealDB's `geo::distance`) and PostgreSQL's
/// `earthdistance` extension.
const EARTH_RADIUS_M: f64 = 6_371_008.8;

/// Metres per statute mile, used to convert a metre radius into the unit
/// PostgreSQL's `earthdistance` point `<@>` operator returns.
const METERS_PER_STATUTE_MILE: f64 = 1609.344;

/// Great-circle (Haversine) distance in metres between two `(lon, lat)` degree
/// pairs on a sphere of radius [`EARTH_RADIUS_M`].
fn haversine_distance_m(lon1_deg: f64, lat1_deg: f64, lon2_deg: f64, lat2_deg: f64) -> f64 {
	let lat1 = lat1_deg.to_radians();
	let lat2 = lat2_deg.to_radians();
	let dlat = (lat2_deg - lat1_deg).to_radians();
	let dlon = (lon2_deg - lon1_deg).to_radians();
	let a = ((dlat * 0.5).sin().powi(2) + lat1.cos() * lat2.cos() * (dlon * 0.5).sin().powi(2))
		.clamp(0.0, 1.0);
	let c = 2.0 * a.sqrt().atan2((1.0 - a).sqrt());
	EARTH_RADIUS_M * c
}

/// Render a geodesic radius predicate for PostgreSQL (`point` + `earthdistance`).
///
/// Pairs an exact `<@>` statute-mile distance filter with a conservative
/// spherical-cap bounding box (`<@ box`), so PostgreSQL's planner can drive a
/// `GiST (point_ops)` bitmap scan when `filter_index = true`.
///
/// The pair is wrapped in parentheses of its own, so it renders as one term
/// like every other comparison: under `or` or `not` the rows it selects never
/// depend on SQL binding `AND` before `OR`.
fn postgres_within_meters_sql(field: &str, lon: f64, lat: f64, radius_m: f64) -> String {
	let miles = radius_m / METERS_PER_STATUTE_MILE;
	// Pad the angular radius by 0.1% so the bounding box is a strict superset
	// of the great-circle disk.
	let angular_rad = (radius_m * 1.001) / EARTH_RADIUS_M;
	let dlat_deg = angular_rad.to_degrees();
	let min_lat = (lat - dlat_deg).max(-90.0);
	let max_lat = (lat + dlat_deg).min(90.0);
	let lat_rad = lat.to_radians();
	let cos_lat = lat_rad.cos();
	if min_lat > -90.0
		&& max_lat < 90.0
		&& angular_rad < std::f64::consts::FRAC_PI_2
		&& angular_rad.sin() < cos_lat
	{
		let dlon_deg = (angular_rad.sin() / cos_lat).asin().to_degrees();
		let min_lon = lon - dlon_deg;
		let max_lon = lon + dlon_deg;
		if min_lon >= -180.0 && max_lon <= 180.0 {
			return format!(
				"({field} <@ box '(({min_lon:.6}, {min_lat:.6}), ({max_lon:.6}, {max_lat:.6}))' \
				 AND ({field} <@> point({lon:?}, {lat:?})) < {miles:.7})"
			);
		}
	}
	format!("({field} <@> point({lon:?}, {lat:?})) < {miles:.7}")
}

/// How a dialect brackets an `IN` list.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ListSyntax {
	/// `IN (a, b)` — ANSI SQL.
	Parens,
	/// `IN [a, b]` — SurrealQL, where a list is an array literal.
	Brackets,
}

impl ListSyntax {
	fn brackets(self) -> (char, char) {
		match self {
			ListSyntax::Parens => ('(', ')'),
			ListSyntax::Brackets => ('[', ']'),
		}
	}
}

/// HASH field a filter column is mirrored into for the Redis vector index.
///
/// Prefixed so a column named `v` cannot collide with the embedding the vector
/// index is defined over.
pub(crate) fn redis_field_name(column: &str) -> String {
	format!("f_{column}")
}

/// A datetime or decimal cell in the form a RediSearch NUMERIC attribute
/// stores, matching what [`FilterScalar::to_redis_number`] renders for a
/// literal: whole epoch seconds, and the decimal's own text, which RediSearch
/// parses into the same double either way.
pub(crate) fn redis_numeric_cell(cell: &BenchValue) -> Option<Result<String>> {
	Some(match cell {
		BenchValue::DateTime(dt) => {
			if dt.timestamp_subsec_nanos() == 0 {
				Ok(dt.timestamp().to_string())
			} else {
				Err(anyhow::anyhow!(
					"redis: datetime {dt} is not a whole second, which a filter column stores as \
					 whole epoch seconds"
				))
			}
		}
		BenchValue::Decimal(d) => Ok(d.to_string()),
		_ => return None,
	})
}

/// Equality between a generated cell and a config literal.
fn equals(cell: &BenchValue, value: &FilterScalar) -> bool {
	match (cell, value) {
		(BenchValue::Bool(a), FilterScalar::Bool(b)) => a == b,
		(BenchValue::String(a), FilterScalar::Text(b)) => a == b,
		// `int_enum` yields whichever integer variant fits, so both are
		// compared through the same ordering path rather than by variant.
		(BenchValue::Int(_) | BenchValue::UInt(_) | BenchValue::Float(_), v) if v.is_numeric() => {
			compare(cell, value) == Some(Ordering::Equal)
		}
		(BenchValue::DateTime(_), FilterScalar::Datetime(_))
		| (BenchValue::Decimal(_), FilterScalar::Decimal(_)) => {
			compare(cell, value) == Some(Ordering::Equal)
		}
		_ => false,
	}
}

/// Ordering between a generated cell and a config literal, when both are
/// numbers, both datetimes or both decimals. `None` for anything else, which
/// callers read as "cannot satisfy an ordering predicate".
fn compare(cell: &BenchValue, value: &FilterScalar) -> Option<Ordering> {
	match (cell, value) {
		// Integer against integer stays in integer arithmetic: an i64 beyond
		// 2^53 does not survive the trip through f64, and a benchmark is
		// entitled to use one as a key-like column.
		(BenchValue::Int(a), FilterScalar::Int(b)) => Some(a.cmp(b)),
		(BenchValue::UInt(a), FilterScalar::Int(b)) => {
			if *b < 0 {
				Some(Ordering::Greater)
			} else {
				Some(a.cmp(&(*b as u64)))
			}
		}
		(BenchValue::DateTime(a), FilterScalar::Datetime(_)) => Some(a.cmp(&value.datetime()?)),
		// Exact: `Decimal` compares by value, so `1.50` equals `1.5`.
		(BenchValue::Decimal(a), FilterScalar::Decimal(_)) => Some(a.cmp(&value.decimal()?)),
		_ => {
			let a = match cell {
				BenchValue::Int(i) => *i as f64,
				BenchValue::UInt(u) => *u as f64,
				BenchValue::Float(f) => *f,
				_ => return None,
			};
			let b = value.as_f64()?;
			a.partial_cmp(&b)
		}
	}
}

#[cfg(test)]
mod test {
	use super::*;
	use crate::dialect::{AnsiSqlDialect, SurrealDBDialect};
	use chrono::TimeZone;
	use std::str::FromStr;

	const TEMPLATE: &str = r#"{
		"number": "int:1..5000",
		"score": "float:0.0..100.0",
		"status": "string_enum:draft,published,archived",
		"city": "string_enum:London,New York",
		"active": "bool",
		"location": "point",
		"created_at": "datetime",
		"price": "decimal",
		"rate": "decimal_enum:0.5,1.25,-3",
		"wide": "decimal_enum:0.1234567890123456",
		"ranged": "decimal:0.0..10.0",
		"request_id": "uuid",
		"embedding": "vector:8"
	}"#;

	fn vp() -> ValueProvider {
		ValueProvider::new(TEMPLATE).unwrap()
	}

	fn columns() -> Columns {
		vp().columns()
	}

	fn filter(json: &str) -> VectorFilter {
		serde_json::from_str(json).unwrap()
	}

	fn row(pairs: Vec<(&str, BenchValue)>) -> BenchValue {
		BenchValue::Object(pairs.into_iter().map(|(k, v)| (k.to_string(), v)).collect())
	}

	/// Every column the predicate tests is mirrored, with its kind.
	fn fields() -> Vec<FilterField> {
		[
			("number", FilterFieldKind::Numeric),
			("score", FilterFieldKind::Numeric),
			("created_at", FilterFieldKind::Numeric),
			("price", FilterFieldKind::Numeric),
			("rate", FilterFieldKind::Numeric),
			("status", FilterFieldKind::Tag),
			("city", FilterFieldKind::Tag),
			("active", FilterFieldKind::Tag),
			("location", FilterFieldKind::Geo),
		]
		.into_iter()
		.map(|(name, kind)| FilterField {
			name: name.to_string(),
			kind,
		})
		.collect()
	}

	fn surreal(f: &VectorFilter) -> String {
		f.to_sql::<SurrealDBDialect>(ListSyntax::Brackets)
	}

	fn ansi(f: &VectorFilter) -> String {
		f.to_sql::<AnsiSqlDialect>(ListSyntax::Parens)
	}

	fn redis(f: &VectorFilter) -> String {
		f.to_redis(&fields()).unwrap()
	}

	fn at(secs: i64) -> BenchValue {
		BenchValue::DateTime(Utc.timestamp_opt(secs, 0).unwrap())
	}

	fn dec(s: &str) -> BenchValue {
		BenchValue::Decimal(Decimal::from_str(s).unwrap())
	}

	/// A full-text match tests a text column for the word, whole and in any
	/// case, and renders as each engine's full-text predicate.
	#[test]
	fn matches_a_word_in_a_text_column() {
		let vp =
			ValueProvider::new(r#"{ "body": "corpus:10;100;1.0", "number": "int:1..9" }"#).unwrap();
		let f = filter(r#"{"name":"t","field":"body","op":"matches","value":"quorlat"}"#);
		f.validate(&vp).unwrap();
		assert!(f.uses_full_text());
		let text = |t: &str| row(vec![("body", BenchValue::String(t.to_string()))]);
		assert!(f.matches(&text("baba quorlat bebe")).unwrap());
		assert!(f.matches(&text("QUORLAT")).unwrap());
		assert!(!f.matches(&text("baba quorlats bebe")).unwrap());
		assert!(!f.matches(&text("xquorlat")).unwrap());
		assert_eq!(surreal(&f), "body @@ 'quorlat'");
		assert_eq!(
			ansi(&f),
			"to_tsvector('english', \"body\") @@ plainto_tsquery('english', 'quorlat')"
		);
		let body = [FilterField {
			name: "body".into(),
			kind: FilterFieldKind::Tag,
		}];
		assert!(f.to_redis(&body).is_err());
		// One word over a text column, nothing else.
		for bad in [
			r#"{"name":"t","field":"body","op":"matches","value":"two words"}"#,
			r#"{"name":"t","field":"body","op":"matches","value":["a","b"]}"#,
			r#"{"name":"t","field":"body","op":"matches","value":5}"#,
			r#"{"name":"t","field":"number","op":"matches","value":"x"}"#,
			// Not under a connective: SurrealDB drives `@@` from the index.
			r#"{"name":"t","and":[{"field":"body","op":"matches","value":"x"}]}"#,
			r#"{"name":"t","not":{"field":"body","op":"matches","value":"x"}}"#,
		] {
			assert!(filter(bad).validate(&vp).is_err(), "{bad}");
		}
		// The predicate selects other rows than an equality on the same column and value.
		let eq = filter(r#"{"name":"t","field":"body","op":"eq","value":"quorlat"}"#);
		assert_ne!(f.fingerprint(), eq.fingerprint());
		assert!(!eq.uses_full_text());
	}

	#[test]
	fn parses_each_scalar_shape() {
		let value = |f: &VectorFilter| f.comparisons()[0].value.clone();
		let f = filter(r#"{"name":"n","field":"number","op":"lte","value":50}"#);
		assert_eq!(value(&f), FilterValue::One(FilterScalar::Int(50)));
		let f = filter(r#"{"name":"n","field":"score","op":"gt","value":12.5}"#);
		assert_eq!(value(&f), FilterValue::One(FilterScalar::Float(12.5)));
		let f = filter(r#"{"name":"n","field":"active","op":"eq","value":true}"#);
		assert_eq!(value(&f), FilterValue::One(FilterScalar::Bool(true)));
		let f = filter(r#"{"name":"n","field":"status","op":"eq","value":"draft"}"#);
		assert_eq!(value(&f), FilterValue::One(FilterScalar::Text("draft".into())));
		let f = filter(r#"{"name":"n","field":"status","op":"in","value":["draft","archived"]}"#);
		assert_eq!(f.comparisons()[0].value.scalars().len(), 2);
		let f = filter(
			r#"{"name":"n","field":"created_at","op":"gte","value":{"datetime":"2020-01-01T00:00:00Z"}}"#,
		);
		assert_eq!(
			value(&f),
			FilterValue::One(FilterScalar::Datetime(DatetimeLiteral(
				"2020-01-01T00:00:00Z".into()
			)))
		);
		let f = filter(r#"{"name":"n","field":"price","op":"lt","value":{"decimal":"12.5"}}"#);
		assert_eq!(
			value(&f),
			FilterValue::One(FilterScalar::Decimal(DecimalLiteral {
				decimal: "12.5".into()
			}))
		);
	}

	/// The TOML a config is written in: a datetime literal as a one-key table
	/// or as an unquoted TOML datetime, a decimal as a quoted one-key table,
	/// and compounds as nested tables.
	#[test]
	fn parses_the_toml_forms() {
		#[derive(Deserialize)]
		struct Doc {
			filters: Vec<VectorFilter>,
		}
		let doc: Doc = toml::from_str(
			r#"
			[[filters]]
			name = "tagged"
			field = "created_at"
			op = "gte"
			value = { datetime = "2020-01-01T00:00:00Z" }

			[[filters]]
			name = "native"
			field = "created_at"
			op = "gte"
			value = 2020-01-01T00:00:00Z

			[[filters]]
			name = "price"
			field = "price"
			op = "in"
			value = [{ decimal = "1.5" }, { decimal = "2" }]

			[[filters]]
			name = "compound"
			and = [
				{ field = "status", op = "eq", value = "published" },
				{ or = [
					{ field = "number", op = "lte", value = 50 },
					{ not = { field = "active", op = "eq", value = true } },
				] },
			]
			"#,
		)
		.unwrap();
		let vp = vp();
		for f in &doc.filters {
			f.validate(&vp).unwrap_or_else(|e| panic!("{}: {e:#}", f.name));
		}
		// The two datetime spellings are one predicate.
		assert_eq!(doc.filters[0].fingerprint(), doc.filters[1].fingerprint());
		assert_eq!(surreal(&doc.filters[1]), "created_at >= d'2020-01-01T00:00:00Z'");
		assert_eq!(surreal(&doc.filters[2]), "price IN [1.5dec, 2dec]");
		assert_eq!(
			surreal(&doc.filters[3]),
			"(status = 'published' AND (number <= 50 OR (!(active = true))))"
		);
	}

	/// A filter round-trips through its serialised form, which is what reaches
	/// the results and the cache.
	#[test]
	fn round_trips_through_serde() {
		for json in [
			r#"{"name":"n","field":"number","op":"lte","value":50}"#,
			r#"{"name":"n","field":"created_at","op":"lt","value":{"datetime":"2020-01-01T00:00:00Z"}}"#,
			r#"{"name":"n","or":[{"field":"price","op":"gt","value":{"decimal":"1.5"}},{"not":{"and":[{"field":"status","op":"eq","value":"draft"}]}}]}"#,
		] {
			let f = filter(json);
			assert_eq!(serde_json::to_string(&f).unwrap(), json);
			assert_eq!(filter(&serde_json::to_string(&f).unwrap()), f);
		}
	}

	/// Malformed predicates are reported for what is wrong with them.
	#[test]
	fn refuses_malformed_predicates() {
		let err = |json: &str| serde_json::from_str::<VectorFilter>(json).unwrap_err().to_string();
		let e = err(r#"{"name":"n","field":"number","op":"lte"}"#);
		assert!(e.contains("needs all of"), "{e}");
		let e = err(r#"{"name":"n","field":"number","op":"lte","value":1,"and":[]}"#);
		assert!(e.contains("exactly one of"), "{e}");
		let e = err(r#"{"name":"n","and":[],"or":[]}"#);
		assert!(e.contains("exactly one of"), "{e}");
		let e = err(r#"{"name":"n"}"#);
		assert!(e.contains("exactly one of"), "{e}");
		// A child has no name of its own, and no key is silently dropped.
		let e = err(r#"{"name":"n","and":[{"name":"x","field":"number","op":"lte","value":1}]}"#);
		assert!(e.contains("unknown field"), "{e}");
		let e = err(r#"{"name":"n","field":"number","op":"lte","value":1,"typo":1}"#);
		assert!(e.contains("unknown field"), "{e}");
		// An empty connective is refused at validation.
		assert!(filter(r#"{"name":"n","and":[]}"#).validate(&vp()).is_err());
		assert!(filter(r#"{"name":"n","or":[]}"#).validate(&vp()).is_err());
	}

	#[test]
	fn matches_numeric_and_categorical_rows() {
		let vp = vp();
		let f = filter(r#"{"name":"n","field":"number","op":"lte","value":50}"#);
		f.validate(&vp).unwrap();
		assert!(f.matches(&row(vec![("number", BenchValue::Int(50))])).unwrap());
		assert!(!f.matches(&row(vec![("number", BenchValue::Int(51))])).unwrap());

		let f = filter(r#"{"name":"n","field":"status","op":"in","value":["draft","archived"]}"#);
		f.validate(&vp).unwrap();
		assert!(f.matches(&row(vec![("status", BenchValue::String("archived".into()))])).unwrap());
		assert!(
			!f.matches(&row(vec![("status", BenchValue::String("published".into()))])).unwrap()
		);

		let f = filter(r#"{"name":"n","field":"active","op":"eq","value":true}"#);
		f.validate(&vp).unwrap();
		assert!(f.matches(&row(vec![("active", BenchValue::Bool(true))])).unwrap());
		assert!(!f.matches(&row(vec![("active", BenchValue::Bool(false))])).unwrap());

		let f = filter(r#"{"name":"n","field":"number","op":"ne","value":7}"#);
		assert!(f.matches(&row(vec![("number", BenchValue::Int(8))])).unwrap());
		assert!(!f.matches(&row(vec![("number", BenchValue::UInt(7))])).unwrap());
	}

	/// Datetime comparisons are by instant, whatever offset the literal was
	/// written in, and render as each engine's datetime literal in UTC.
	#[test]
	fn datetime_filters() {
		let vp = vp();
		// 2020-01-01T00:00:00Z, written an hour ahead.
		let f = filter(
			r#"{"name":"d","field":"created_at","op":"lt","value":{"datetime":"2020-01-01T01:00:00+01:00"}}"#,
		);
		f.validate(&vp).unwrap();
		let t = 1_577_836_800;
		assert!(f.matches(&row(vec![("created_at", at(t - 1))])).unwrap());
		assert!(!f.matches(&row(vec![("created_at", at(t))])).unwrap());
		assert_eq!(surreal(&f), "created_at < d'2020-01-01T00:00:00Z'");
		assert_eq!(ansi(&f), r#""created_at" < TIMESTAMP '2020-01-01 00:00:00'"#);
		assert_eq!(redis(&f), "@f_created_at:[-inf (1577836800]");

		let f = filter(
			r#"{"name":"d","field":"created_at","op":"in","value":[{"datetime":"1970-01-01T00:00:00Z"},{"datetime":"2020-01-01T00:00:00Z"}]}"#,
		);
		f.validate(&vp).unwrap();
		assert!(f.matches(&row(vec![("created_at", at(0))])).unwrap());
		assert!(f.matches(&row(vec![("created_at", at(t))])).unwrap());
		assert!(!f.matches(&row(vec![("created_at", at(1))])).unwrap());
		assert_eq!(surreal(&f), "created_at IN [d'1970-01-01T00:00:00Z', d'2020-01-01T00:00:00Z']");
		assert_eq!(
			ansi(&f),
			r#""created_at" IN (TIMESTAMP '1970-01-01 00:00:00', TIMESTAMP '2020-01-01 00:00:00')"#
		);
		assert_eq!(redis(&f), "(@f_created_at:[0 0] | @f_created_at:[1577836800 1577836800])");

		for bad in [
			// No offset: which instant is meant depends on where it is read.
			r#"{"datetime":"2020-01-01T00:00:00"}"#,
			r#"{"datetime":"2020-01-01"}"#,
			r#"{"datetime":"yesterday"}"#,
			// Not a whole second.
			r#"{"datetime":"2020-01-01T00:00:00.5Z"}"#,
			// Written in year 9999 or year 1, but in year 10000 or year 0 in UTC,
			// which is the time each engine is sent.
			r#"{"datetime":"9999-12-31T23:00:00-02:00"}"#,
			r#"{"datetime":"0001-01-01T00:30:00+01:00"}"#,
			// A string, a number, or a decimal is not a datetime.
			r#""2020-01-01T00:00:00Z""#,
			r#"1577836800"#,
			r#"{"decimal":"1"}"#,
		] {
			let json = format!(r#"{{"name":"d","field":"created_at","op":"lt","value":{bad}}}"#);
			assert!(filter(&json).validate(&vp).is_err(), "{bad}");
		}
		// The bounds themselves are fine.
		for ok in ["9999-12-31T23:59:59Z", "9999-12-31T21:59:59-02:00", "0001-01-01T00:00:00Z"] {
			let json = format!(
				r#"{{"name":"d","field":"created_at","op":"lt","value":{{"datetime":"{ok}"}}}}"#
			);
			filter(&json).validate(&vp).unwrap();
		}
		let f = filter(
			r#"{"name":"d","field":"created_at","op":"lt","value":{"datetime":"9999-12-31T21:59:59-02:00"}}"#,
		);
		assert_eq!(ansi(&f), r#""created_at" < TIMESTAMP '9999-12-31 23:59:59'"#);
		// A datetime literal on a column of another type.
		let f = filter(
			r#"{"name":"d","field":"number","op":"lt","value":{"datetime":"2020-01-01T00:00:00Z"}}"#,
		);
		assert!(f.validate(&vp).is_err());
	}

	/// Decimal comparisons are exact, and render as each engine's decimal
	/// literal and RediSearch number.
	#[test]
	fn decimal_filters() {
		let vp = vp();
		let f = filter(r#"{"name":"p","field":"price","op":"gte","value":{"decimal":"12.5"}}"#);
		f.validate(&vp).unwrap();
		assert!(f.matches(&row(vec![("price", dec("12.5000"))])).unwrap());
		assert!(f.matches(&row(vec![("price", dec("12.5001"))])).unwrap());
		assert!(!f.matches(&row(vec![("price", dec("12.4999"))])).unwrap());
		assert_eq!(surreal(&f), "price >= 12.5dec");
		assert_eq!(ansi(&f), r#""price" >= 12.5"#);
		assert_eq!(redis(&f), "@f_price:[12.5 +inf]");

		// Equality by value, not by spelling.
		let f = filter(r#"{"name":"p","field":"rate","op":"eq","value":{"decimal":"1.250"}}"#);
		f.validate(&vp).unwrap();
		assert!(f.matches(&row(vec![("rate", dec("1.25"))])).unwrap());
		assert!(!f.matches(&row(vec![("rate", dec("0.5"))])).unwrap());
		let other = filter(r#"{"name":"p","field":"rate","op":"eq","value":{"decimal":"1.25"}}"#);
		assert_eq!(f.fingerprint(), other.fingerprint());

		let f = filter(
			r#"{"name":"p","field":"rate","op":"in","value":[{"decimal":"-3"},{"decimal":"0.5"}]}"#,
		);
		f.validate(&vp).unwrap();
		assert!(f.matches(&row(vec![("rate", dec("-3"))])).unwrap());
		assert_eq!(surreal(&f), "rate IN [-3dec, 0.5dec]");
		assert_eq!(ansi(&f), r#""rate" IN (-3, 0.5)"#);
		assert_eq!(redis(&f), "(@f_rate:[-3 -3] | @f_rate:[0.5 0.5])");

		for bad in [
			// More digits than an f64 keeps apart, or than NUMERIC(38, 10) keeps.
			r#"{"decimal":"1234567890.123456"}"#,
			r#"{"decimal":"0.00000000001"}"#,
			r#"{"decimal":"abc"}"#,
			r#"{"decimal":"1e"}"#,
			// The exact parser reads plain notation only.
			r#"{"decimal":"1e5"}"#,
			// Past 28 places: rounded, these would read as 0 and 0.5, values
			// within the limits that they do not name.
			r#"{"decimal":"0.00000000000000000000000000001"}"#,
			r#"{"decimal":"0.49999999999999999999999999996"}"#,
			// A number is an f64 before it is a decimal.
			r#"12.5"#,
			r#""12.5""#,
		] {
			let json = format!(r#"{{"name":"p","field":"price","op":"gt","value":{bad}}}"#);
			assert!(filter(&json).validate(&vp).is_err(), "{bad}");
		}
		// The limits themselves are fine.
		let f = filter(
			r#"{"name":"p","field":"price","op":"gt","value":{"decimal":"12345.0123456789"}}"#,
		);
		f.validate(&vp).unwrap();
		// Columns whose generated values not every engine holds exactly.
		for field in ["wide", "ranged"] {
			let json =
				format!(r#"{{"name":"p","field":"{field}","op":"gt","value":{{"decimal":"1"}}}}"#);
			let e = filter(&json).validate(&vp).unwrap_err().to_string();
			assert!(e.contains("not every engine"), "{field}: {e}");
		}
	}

	/// `and`, `or` and `not` evaluate as boolean logic over their children,
	/// to any depth, and render fully parenthesised in every dialect.
	#[test]
	fn compound_filters() {
		let vp = vp();
		let f = filter(
			r#"{"name":"c","and":[
				{"field":"status","op":"eq","value":"published"},
				{"or":[
					{"field":"number","op":"lte","value":50},
					{"field":"created_at","op":"gte","value":{"datetime":"2020-01-01T00:00:00Z"}}
				]},
				{"not":{"field":"city","op":"in","value":["London","New York"]}}
			]}"#,
		);
		f.validate(&vp).unwrap();
		let t = 1_577_836_800;
		let r = |status: &str, number: i64, created: i64, city: &str| {
			row(vec![
				("status", BenchValue::String(status.into())),
				("number", BenchValue::Int(number)),
				("created_at", at(created)),
				("city", BenchValue::String(city.into())),
			])
		};
		assert!(f.matches(&r("published", 50, 0, "Paris")).unwrap());
		assert!(f.matches(&r("published", 51, t, "Paris")).unwrap());
		assert!(!f.matches(&r("published", 51, t - 1, "Paris")).unwrap());
		assert!(!f.matches(&r("draft", 1, t, "Paris")).unwrap());
		assert!(!f.matches(&r("published", 1, t, "London")).unwrap());
		assert!(!f.matches(&r("published", 1, t, "New York")).unwrap());

		assert_eq!(
			surreal(&f),
			"(status = 'published' AND (number <= 50 OR created_at >= d'2020-01-01T00:00:00Z') \
			 AND (!(city IN ['London', 'New York'])))"
		);
		assert_eq!(
			ansi(&f),
			r#"("status" = 'published' AND ("number" <= 50 OR "created_at" >= TIMESTAMP '2020-01-01 00:00:00') AND (NOT ("city" IN ('London', 'New York'))))"#
		);
		assert_eq!(
			redis(&f),
			r"(@f_status:{published} (@f_number:[-inf 50] | @f_created_at:[1577836800 +inf]) -(@f_city:{London|New\ York}))"
		);

		// `not` over a composite negates the whole group.
		let f = filter(
			r#"{"name":"c","not":{"or":[
				{"field":"active","op":"eq","value":true},
				{"field":"price","op":"lt","value":{"decimal":"10"}}
			]}}"#,
		);
		f.validate(&vp).unwrap();
		let r = |active: bool, price: &str| {
			row(vec![("active", BenchValue::Bool(active)), ("price", dec(price))])
		};
		assert!(f.matches(&r(false, "10")).unwrap());
		assert!(!f.matches(&r(true, "10")).unwrap());
		assert!(!f.matches(&r(false, "9.9999")).unwrap());
		assert_eq!(surreal(&f), "(!(active = true OR price < 10dec))");
		assert_eq!(ansi(&f), r#"(NOT ("active" = true OR "price" < 10))"#);
		assert_eq!(redis(&f), "-((@f_active:{true} | @f_price:[-inf (10]))");

		// A double negation selects what its inner predicate does.
		let inner = r#"{"or":[
			{"field":"active","op":"ne","value":true},
			{"field":"price","op":"ne","value":{"decimal":"10"}}
		]}"#;
		let f = filter(&format!(r#"{{"name":"c","not":{{"not":{inner}}}}}"#));
		let g = filter(&format!(r#"{{"name":"c",{}}}"#, &inner[1..inner.len() - 1]));
		f.validate(&vp).unwrap();
		for (active, price) in [(true, "10"), (true, "9"), (false, "10"), (false, "9")] {
			assert_eq!(
				f.matches(&r(active, price)).unwrap(),
				g.matches(&r(active, price)).unwrap(),
				"{active} {price}"
			);
		}
		assert!(!f.matches(&r(true, "10")).unwrap());
		assert_eq!(surreal(&f), "(!(!(active != true OR price != 10dec)))");
		assert_eq!(ansi(&f), r#"(NOT (NOT ("active" != true OR "price" != 10)))"#);
		assert_eq!(redis(&f), "-(-((-@f_active:{true} | -@f_price:[10 10])))");

		// Every comparison is reachable, so every column gets mirrored and
		// indexed.
		let fields: Vec<&str> = f.comparisons().iter().map(|c| c.field.as_str()).collect();
		assert_eq!(fields, vec!["active", "price"]);

		// A comparison anywhere in the tree on a column that was not mirrored
		// is refused, not rendered into a query that matches nothing.
		let f = filter(
			r#"{"name":"c","and":[{"field":"status","op":"eq","value":"draft"},{"field":"number","op":"lte","value":5}]}"#,
		);
		let only_status: Vec<FilterField> = fields_named(&["status"]);
		assert!(f.to_redis(&only_status).is_err());
		// And an invalid comparison anywhere invalidates the filter.
		let f = filter(
			r#"{"name":"c","or":[{"field":"status","op":"eq","value":"draft"},{"not":{"field":"status","op":"gt","value":"x"}}]}"#,
		);
		assert!(f.validate(&vp).is_err());
	}

	fn fields_named(names: &[&str]) -> Vec<FilterField> {
		fields().into_iter().filter(|f| names.contains(&f.name.as_str())).collect()
	}

	/// The mirror writes a datetime or decimal cell in the encoding the query
	/// renders the literal in.
	#[test]
	fn redis_cells_match_redis_literals() {
		let t = Utc.timestamp_opt(1_577_836_800, 0).unwrap();
		assert_eq!(redis_numeric_cell(&BenchValue::DateTime(t)).unwrap().unwrap(), "1577836800");
		let fractional = Utc.timestamp_opt(1, 5).unwrap();
		assert!(redis_numeric_cell(&BenchValue::DateTime(fractional)).unwrap().is_err());
		assert_eq!(redis_numeric_cell(&dec("12.5000")).unwrap().unwrap(), "12.5000");
		assert!(redis_numeric_cell(&BenchValue::Int(1)).is_none());
	}

	#[test]
	fn ordering_survives_integers_beyond_f64_precision() {
		// 2^53 and its successor collapse to the same f64, so an i64 path is
		// the only one that can tell them apart.
		let f = filter(r#"{"name":"n","field":"number","op":"gt","value":9007199254740992}"#);
		assert!(!f.matches(&row(vec![("number", BenchValue::Int(9007199254740992))])).unwrap());
		assert!(f.matches(&row(vec![("number", BenchValue::Int(9007199254740993))])).unwrap());
	}

	#[test]
	fn missing_field_is_an_error_not_a_silent_miss() {
		let f = filter(r#"{"name":"n","field":"number","op":"lte","value":50}"#);
		assert!(f.matches(&row(vec![("other", BenchValue::Int(1))])).is_err());
	}

	#[test]
	fn rejects_predicates_the_harness_cannot_honour() {
		let vp = vp();
		for bad in [
			// Unknown column.
			r#"{"name":"n","field":"nope","op":"eq","value":1}"#,
			// Column type with no agreed cross-engine comparison.
			r#"{"name":"n","field":"request_id","op":"eq","value":"x"}"#,
			// Ordering against a label.
			r#"{"name":"n","field":"status","op":"gt","value":"draft"}"#,
			r#"{"name":"n","field":"active","op":"lt","value":true}"#,
			// Numeric column against a label.
			r#"{"name":"n","field":"number","op":"eq","value":"draft"}"#,
			// Label column against a number.
			r#"{"name":"n","field":"status","op":"eq","value":3}"#,
			// Text column against a boolean, and the reverse.
			r#"{"name":"n","field":"status","op":"eq","value":true}"#,
			r#"{"name":"n","field":"active","op":"eq","value":"true"}"#,
			// `in` with a single value, and a scalar op with a list.
			r#"{"name":"n","field":"number","op":"in","value":1}"#,
			r#"{"name":"n","field":"number","op":"eq","value":[1,2]}"#,
			r#"{"name":"n","field":"number","op":"lt","value":[1,2]}"#,
			// Empty list.
			r#"{"name":"n","field":"number","op":"in","value":[]}"#,
			// Unnamed.
			r#"{"name":"  ","field":"number","op":"eq","value":1}"#,
			// A literal the renderers cannot quote identically everywhere.
			r#"{"name":"n","field":"status","op":"eq","value":"o'brien"}"#,
		] {
			assert!(filter(bad).validate(&vp).is_err(), "{bad}");
		}
	}

	#[test]
	fn renders_sql_per_dialect() {
		let f = filter(r#"{"name":"n","field":"number","op":"lte","value":50}"#);
		assert_eq!(ansi(&f), r#""number" <= 50"#);
		assert_eq!(surreal(&f), "number <= 50");

		let f = filter(r#"{"name":"n","field":"status","op":"in","value":["draft","archived"]}"#);
		assert_eq!(ansi(&f), r#""status" IN ('draft', 'archived')"#);
		assert_eq!(surreal(&f), "status IN ['draft', 'archived']");

		let f = filter(r#"{"name":"n","field":"active","op":"eq","value":false}"#);
		assert_eq!(surreal(&f), "active = false");

		// A whole float keeps its decimal point rather than becoming an int.
		let f = filter(r#"{"name":"n","field":"score","op":"gte","value":2.0}"#);
		assert_eq!(surreal(&f), "score >= 2.0");
	}

	#[test]
	fn renders_redis_query_expressions() {
		let f = filter(r#"{"name":"n","field":"number","op":"lte","value":50}"#);
		assert_eq!(redis(&f), "@f_number:[-inf 50]");
		let f = filter(r#"{"name":"n","field":"number","op":"gt","value":50}"#);
		assert_eq!(redis(&f), "@f_number:[(50 +inf]");
		let f = filter(r#"{"name":"n","field":"number","op":"eq","value":7}"#);
		assert_eq!(redis(&f), "@f_number:[7 7]");
		let f = filter(r#"{"name":"n","field":"number","op":"in","value":[1,2]}"#);
		assert_eq!(redis(&f), "(@f_number:[1 1] | @f_number:[2 2])");

		let f = filter(r#"{"name":"n","field":"status","op":"eq","value":"draft"}"#);
		assert_eq!(redis(&f), "@f_status:{draft}");
		let f = filter(r#"{"name":"n","field":"status","op":"ne","value":"draft"}"#);
		assert_eq!(redis(&f), "-@f_status:{draft}");
		let f = filter(r#"{"name":"n","field":"status","op":"in","value":["draft","archived"]}"#);
		assert_eq!(redis(&f), "@f_status:{draft|archived}");
		// A space inside a tag is escaped rather than splitting the term.
		let f = filter(r#"{"name":"n","field":"city","op":"eq","value":"New York"}"#);
		assert_eq!(redis(&f), r"@f_city:{New\ York}");
		// Ordering has no meaning on a TAG field, and is refused rather than
		// silently rendered as something else.
		let f = filter(r#"{"name":"n","field":"status","op":"gt","value":"draft"}"#);
		assert!(f.to_redis(&fields()).is_err());
	}

	#[test]
	fn fingerprint_separates_predicates_and_ignores_the_name() {
		let a = filter(r#"{"name":"a","field":"number","op":"lte","value":50}"#);
		let renamed = filter(r#"{"name":"b","field":"number","op":"lte","value":50}"#);
		// Renaming does not change which rows are selected, so it must not
		// invalidate a cached answer key.
		assert_eq!(a.fingerprint(), renamed.fingerprint());
		// A single comparison keeps the digest it had before compounds, so
		// answer keys cached then still hit.
		assert_eq!(a.fingerprint(), "number\u{1e}Lte\u{1e}[i:50]");

		let widened = filter(r#"{"name":"a","field":"number","op":"lte","value":500}"#);
		assert_ne!(a.fingerprint(), widened.fingerprint());
		let other_op = filter(r#"{"name":"a","field":"number","op":"lt","value":50}"#);
		assert_ne!(a.fingerprint(), other_op.fingerprint());
		let other_field = filter(r#"{"name":"a","field":"score","op":"lte","value":50}"#);
		assert_ne!(a.fingerprint(), other_field.fingerprint());
		// A list and the concatenation of its parts must not collide.
		let list = filter(r#"{"name":"a","field":"status","op":"in","value":["a","b"]}"#);
		let single = filter(r#"{"name":"a","field":"status","op":"in","value":["a,b"]}"#);
		assert_ne!(list.fingerprint(), single.fingerprint());

		// Compounds: the connective, the nesting and the order of children all
		// count.
		let x = r#"{"field":"number","op":"lte","value":50}"#;
		let y = r#"{"field":"status","op":"eq","value":"draft"}"#;
		let shapes = [
			format!(r#"{{"name":"a","and":[{x},{y}]}}"#),
			format!(r#"{{"name":"a","or":[{x},{y}]}}"#),
			format!(r#"{{"name":"a","and":[{y},{x}]}}"#),
			format!(r#"{{"name":"a","and":[{x},{{"or":[{y}]}}]}}"#),
			format!(r#"{{"name":"a","and":[{x}]}}"#),
			format!(r#"{{"name":"a","not":{x}}}"#),
			format!(r#"{{"name":"a","not":{{"not":{x}}}}}"#),
		];
		let mut seen = vec![a.fingerprint()];
		for json in &shapes {
			let fp = filter(json).fingerprint();
			assert!(!seen.contains(&fp), "collision for {json}");
			seen.push(fp);
		}
	}

	#[test]
	fn field_kind_follows_the_column_type() {
		let cols = columns();
		let kind = |field: &str| {
			let json = format!(r#"{{"name":"n","field":"{field}","op":"eq","value":1}}"#);
			filter(&json).comparisons()[0].field_kind(&cols)
		};
		assert_eq!(kind("number"), Some(FilterFieldKind::Numeric));
		assert_eq!(kind("score"), Some(FilterFieldKind::Numeric));
		assert_eq!(kind("created_at"), Some(FilterFieldKind::Numeric));
		assert_eq!(kind("price"), Some(FilterFieldKind::Numeric));
		assert_eq!(kind("status"), Some(FilterFieldKind::Tag));
		assert_eq!(kind("active"), Some(FilterFieldKind::Tag));
		assert_eq!(kind("request_id"), None);
	}

	#[test]
	fn column_type_follows_the_schema() {
		let cols = columns();
		let ty = |field: &str| {
			let json = format!(r#"{{"name":"n","field":"{field}","op":"eq","value":1}}"#);
			filter(&json).comparisons()[0].column_type(&cols)
		};
		assert_eq!(ty("number"), Some(FilterColumnType::Int));
		assert_eq!(ty("score"), Some(FilterColumnType::Float));
		assert_eq!(ty("status"), Some(FilterColumnType::String));
		assert_eq!(ty("active"), Some(FilterColumnType::Bool));
		assert_eq!(ty("created_at"), Some(FilterColumnType::Datetime));
		assert_eq!(ty("price"), Some(FilterColumnType::Decimal));
		assert_eq!(ty("location"), Some(FilterColumnType::Point));
	}

	#[test]
	fn matches_and_renders_within_meters() {
		let vp = vp();
		let f = filter(
			r#"{"name":"r50","field":"location","op":"within_m","value":[2.3522,48.8566,50000]}"#,
		);
		f.validate(&vp).unwrap();
		assert_eq!(f.comparisons()[0].field_kind(&vp.columns()), Some(FilterFieldKind::Geo));
		// Paris itself (0 m) and Versailles (~17 km) are within 50 km; Lyon (~392 km) is not.
		assert!(f.matches(&row(vec![("location", BenchValue::Point(2.3522, 48.8566))])).unwrap());
		assert!(f.matches(&row(vec![("location", BenchValue::Point(2.1204, 48.8049))])).unwrap());
		assert!(!f.matches(&row(vec![("location", BenchValue::Point(4.8357, 45.7640))])).unwrap());
		assert_eq!(surreal(&f), "geo::distance(location, (2.3522, 48.8566)) < 50000");
		let pg = ansi(&f);
		assert!(pg.starts_with(r#"("location" <@ box '"#), "{pg}");
		assert!(
			pg.ends_with(r#"AND ("location" <@> point(2.3522, 48.8566)) < 31.0685596)"#),
			"{pg}"
		);
		assert_eq!(redis(&f), "@f_location:[2.3522 48.8566 50000 m]");

		// A radius composes like any other comparison.
		let f = filter(
			r#"{"name":"c","and":[
				{"field":"location","op":"within_m","value":[2.3522,48.8566,50000]},
				{"not":{"field":"active","op":"eq","value":true}}
			]}"#,
		);
		f.validate(&vp).unwrap();
		let r = |active: bool| {
			row(vec![
				("location", BenchValue::Point(2.1204, 48.8049)),
				("active", BenchValue::Bool(active)),
			])
		};
		assert!(f.matches(&r(false)).unwrap());
		assert!(!f.matches(&r(true)).unwrap());
		assert_eq!(
			surreal(&f),
			"(geo::distance(location, (2.3522, 48.8566)) < 50000 AND (!(active = true)))"
		);
		assert_eq!(redis(&f), "(@f_location:[2.3522 48.8566 50000 m] -(@f_active:{true}))");

		// In SQL the bounding box and the distance stay one term under `or`
		// and `not`, rather than relying on `AND` binding before `OR`.
		let within = r#"{"field":"location","op":"within_m","value":[2.3522,48.8566,50000]}"#;
		let pg_within = ansi(&filter(&format!(r#"{{"name":"w",{}"#, &within[1..])));
		let f = filter(&format!(
			r#"{{"name":"o","or":[{within},{{"field":"active","op":"eq","value":true}}]}}"#
		));
		f.validate(&vp).unwrap();
		assert_eq!(ansi(&f), format!(r#"({pg_within} OR "active" = true)"#));
		let f = filter(&format!(r#"{{"name":"n","not":{within}}}"#));
		f.validate(&vp).unwrap();
		assert_eq!(ansi(&f), format!("(NOT ({pg_within}))"));

		// `within_m` needs a point column, and a point column needs `within_m`.
		for bad in [
			r#"{"name":"r","field":"number","op":"within_m","value":[2.3522,48.8566,50000]}"#,
			r#"{"name":"r","field":"location","op":"eq","value":1}"#,
			r#"{"name":"r","field":"location","op":"within_m","value":[2.3522,48.8566]}"#,
			r#"{"name":"r","field":"location","op":"within_m","value":[200,48.8566,50000]}"#,
			r#"{"name":"r","field":"location","op":"within_m","value":[2.3522,48.8566,0]}"#,
		] {
			assert!(filter(bad).validate(&vp).is_err(), "{bad}");
		}
	}

	/// Generated datetime and decimal cells, written back as literals, select
	/// themselves in-process, and render for RediSearch in the same text the
	/// mirror stores them in, at a precision that keeps neighbours apart. The
	/// engines themselves are checked by the bruteforce legs and match counts.
	#[test]
	fn typed_literals_render_the_value_they_parse_to() {
		let mut vp = vp();
		for _ in 0..200 {
			let r = vp.generate_value();
			let (Some(BenchValue::DateTime(dt)), Some(BenchValue::Decimal(price))) =
				(r.get_field("created_at"), r.get_field("price"))
			else {
				panic!("generated row lacks a datetime `created_at` or a decimal `price`");
			};
			// The generated cell, written as a literal, selects exactly itself.
			let lit = format!(
				r#"{{"name":"x","and":[
					{{"field":"created_at","op":"eq","value":{{"datetime":"{}"}}}},
					{{"field":"price","op":"eq","value":{{"decimal":"{price}"}}}}
				]}}"#,
				dt.to_rfc3339()
			);
			let f = filter(&lit);
			f.validate(&vp).unwrap();
			assert!(f.matches(&r).unwrap());
			// Redis: the mirrored cell and the rendered literal are the same
			// text, so RediSearch parses both to the same double.
			let mirrored_dt = redis_numeric_cell(&BenchValue::DateTime(*dt)).unwrap().unwrap();
			let mirrored_price = redis_numeric_cell(&BenchValue::Decimal(*price)).unwrap().unwrap();
			assert_eq!(
				redis(&f),
				format!(
					"(@f_created_at:[{mirrored_dt} {mirrored_dt}] @f_price:[{mirrored_price} {mirrored_price}])"
				)
			);
			// And the double is exact enough to keep the decimal apart from
			// its neighbours one unit in the last place away.
			let ulp = Decimal::new(1, 4);
			let as_f64 = |d: Decimal| d.to_string().parse::<f64>().unwrap();
			assert!(as_f64(*price - ulp) < as_f64(*price));
			assert!(as_f64(*price) < as_f64(*price + ulp));
		}
	}
}
