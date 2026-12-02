use crate::Scan;
use crate::benchmark::NOT_SUPPORTED_ERROR;
use crate::valueprovider::{ColumnType, Columns};
use anyhow::{Result, bail};
#[cfg(feature = "mongodb")]
use mongodb::bson::{Document, doc, to_document};

/// Per-database-family helpers for SQL identifier escaping and projection /
/// scan-clause assembly. Datetime / UUID formatting used to live here, but the
/// `ValueProvider` now produces native [`crate::value::BenchValue`] variants,
/// so each backend converts directly without round-tripping through strings.
pub(crate) trait Dialect {
	/// Escape a field/identifier for inclusion in a SQL statement.
	fn escape_field(field: String) -> String {
		field
	}

	/// A full-text match of the single-word string `literal` against the text
	/// column `field`, already escaped: SurrealQL's `@@`, served by a full-text
	/// index on the column.
	fn full_text_match(field: String, literal: String) -> String {
		format!("{field} @@ {literal}")
	}
}

// --------------------------------------------------
// Default
// --------------------------------------------------

pub(crate) struct DefaultDialect();

impl Dialect for DefaultDialect {}

// --------------------------------------------------
// SQL
// --------------------------------------------------

pub(crate) struct AnsiSqlDialect();

impl Dialect for AnsiSqlDialect {
	fn escape_field(field: String) -> String {
		format!("\"{field}\"")
	}

	/// The `english` text-search configuration the full-text index on the
	/// column is built with, so the GIN index serves the match.
	fn full_text_match(field: String, literal: String) -> String {
		format!("to_tsvector('english', {field}) @@ plainto_tsquery('english', {literal})")
	}
}

impl AnsiSqlDialect {
	/// Constructs the column list for an `INSERT` statement.
	pub(crate) fn insert_columns(columns: &Columns) -> String {
		columns
			.0
			.iter()
			.map(|(name, _)| Self::escape_field(name.clone()))
			.collect::<Vec<String>>()
			.join(", ")
	}

	/// Constructs the `(column list, placeholder list)` for a `INSERT` statement.
	pub(crate) fn create_clause(columns: &Columns) -> (String, String) {
		let column_list = Self::insert_columns(columns);
		let placeholders =
			(2..=1 + columns.0.len()).map(|i| format!("${i}")).collect::<Vec<_>>().join(", ");
		(column_list, placeholders)
	}

	/// Constructs the `SET` clause for a `UPDATE` statement.
	pub(crate) fn update_clause(columns: &Columns) -> String {
		columns
			.0
			.iter()
			.enumerate()
			.map(|(i, (name, _))| format!("{} = ${}", Self::escape_field(name.clone()), i + 2))
			.collect::<Vec<_>>()
			.join(", ")
	}

	/// Constructs the WHERE clause for a [S]can test
	pub fn filter_clause(scan: &Scan) -> Result<String> {
		if let Some(ref c) = scan.condition {
			if let Some(ref c) = c.sql {
				return Ok(format!("WHERE {c}"));
			} else {
				bail!(NOT_SUPPORTED_ERROR);
			}
		}
		Ok(String::new())
	}

	/// Constructs the ORDER BY clause for [S]can tests
	pub fn order_by_clause(scan: &Scan) -> Result<String> {
		match &scan.order_by {
			None => Ok(String::new()),
			Some(o) => match &o.sql {
				Some(s) if !s.is_empty() => Ok(format!("ORDER BY {s}")),
				_ => bail!(NOT_SUPPORTED_ERROR),
			},
		}
	}
}

// --------------------------------------------------
// PostgreSQL
// --------------------------------------------------

pub(crate) struct PostgresDialect();

impl PostgresDialect {
	/// Prefer `condition.postgres`, then generic `condition.sql`.
	pub fn filter_clause(scan: &Scan) -> Result<String> {
		if let Some(ref c) = scan.condition {
			if let Some(ref frag) = c.postgres {
				return Ok(format!("WHERE {frag}"));
			}
			if let Some(ref frag) = c.sql {
				return Ok(format!("WHERE {frag}"));
			}
			bail!(NOT_SUPPORTED_ERROR);
		}
		Ok(String::new())
	}

	/// Bench `tags.*` denotes a JSON array index; PostgreSQL has no Surreal-style path — index the JSONB column (same idea as SQLite).
	pub(crate) fn btree_index_key_list(columns: &Columns, spec: &crate::Index) -> String {
		spec.fields
			.iter()
			.map(|field| {
				if let Some(base) = field.strip_suffix(".*")
					&& let Some((_, col_type)) = columns.0.iter().find(|(n, _)| n == base)
					&& matches!(col_type, ColumnType::Array | ColumnType::Object)
				{
					return AnsiSqlDialect::escape_field(base.to_string());
				}
				AnsiSqlDialect::escape_field(field.clone())
			})
			.collect::<Vec<_>>()
			.join(", ")
	}

	/// JSONB array/object columns targeted by Surreal-style `tags.*` wildcard specs.
	///
	/// The `[string] CONTAINS string` scan filters these with the `@>` containment
	/// operator, which only a GIN index (`jsonb_path_ops`) can serve — a B-tree on
	/// the column is unusable. Returned escaped, ready for a `USING GIN (...)` clause.
	pub(crate) fn gin_containment_columns(columns: &Columns, spec: &crate::Index) -> Vec<String> {
		spec.fields
			.iter()
			.filter_map(|field| {
				let base = field.strip_suffix(".*")?;
				let (_, col_type) = columns.0.iter().find(|(n, _)| n == base)?;
				matches!(col_type, ColumnType::Array | ColumnType::Object)
					.then(|| AnsiSqlDialect::escape_field(base.to_string()))
			})
			.collect()
	}
}

// --------------------------------------------------
// SQLite
// --------------------------------------------------

pub(crate) struct SqliteDialect();

impl SqliteDialect {
	/// Prefer `condition.sqlite`, then fall back to generic `condition.sql`.
	pub fn filter_clause(scan: &Scan) -> Result<String> {
		if let Some(ref c) = scan.condition {
			if let Some(ref frag) = c.sqlite {
				return Ok(format!("WHERE {frag}"));
			}
			if let Some(ref frag) = c.sql {
				return Ok(format!("WHERE {frag}"));
			}
			bail!(NOT_SUPPORTED_ERROR);
		}
		Ok(String::new())
	}

	/// Bench `tags.*` denotes a JSON array index; SQLite has no multi-valued btree — index the stored JSON column instead.
	pub(crate) fn btree_index_key_list(columns: &Columns, spec: &crate::Index) -> String {
		spec.fields
			.iter()
			.map(|field| {
				if let Some(base) = field.strip_suffix(".*")
					&& let Some((_, col_type)) = columns.0.iter().find(|(n, _)| n == base)
					&& matches!(col_type, ColumnType::Array | ColumnType::Object)
				{
					return AnsiSqlDialect::escape_field(base.to_string());
				}
				AnsiSqlDialect::escape_field(field.clone())
			})
			.collect::<Vec<_>>()
			.join(", ")
	}
}

// --------------------------------------------------
// MySQL
// --------------------------------------------------

pub(crate) struct MySqlDialect();

impl Dialect for MySqlDialect {
	fn escape_field(field: String) -> String {
		format!("`{field}`")
	}
}

impl MySqlDialect {
	/// Escaped identifiers for each non-id column
	pub(crate) fn escaped_columns(columns: &Columns) -> Vec<String> {
		columns.0.iter().map(|(name, _)| Self::escape_field(name.clone())).collect()
	}

	/// Constructs the `(column list, placeholder list)` for a `INSERT` statement.
	pub(crate) fn create_clause(columns: &Columns) -> (String, String) {
		let column_list = columns
			.0
			.iter()
			.map(|(name, _)| Self::escape_field(name.clone()))
			.collect::<Vec<String>>()
			.join(", ");
		let placeholders = (0..columns.0.len()).map(|_| "?").collect::<Vec<_>>().join(", ");
		(column_list, placeholders)
	}

	/// Constructs the `SET` clause for a `UPDATE` statement.
	pub(crate) fn update_clause(columns: &Columns) -> String {
		columns
			.0
			.iter()
			.map(|(name, _)| format!("{} = ?", Self::escape_field(name.clone())))
			.collect::<Vec<_>>()
			.join(", ")
	}

	/// Constructs the WHERE clause for [S]can tests
	pub fn filter_clause(scan: &Scan) -> Result<String> {
		if let Some(ref c) = scan.condition {
			if let Some(ref c) = c.mysql {
				return Ok(format!("WHERE {c}"));
			} else {
				bail!(NOT_SUPPORTED_ERROR);
			}
		}
		Ok(String::new())
	}

	/// Constructs the ORDER BY clause for [S]can tests
	pub fn order_by_clause(scan: &Scan) -> Result<String> {
		match &scan.order_by {
			None => Ok(String::new()),
			Some(o) => match &o.mysql {
				Some(s) if !s.is_empty() => Ok(format!("ORDER BY {s}")),
				_ => bail!(NOT_SUPPORTED_ERROR),
			},
		}
	}

	/// InnoDB btree indexes require a prefix length on [`ColumnType::String`] (`TEXT`) columns.
	///
	/// Bench specs may use Surreal-style `tags.*` on JSON array columns; map those to a MySQL 8
	/// [multi-valued index](https://dev.mysql.com/doc/refman/8.0/en/create-index.html#create-index-multi-valued)
	/// expression instead of a bogus column name.
	pub(crate) fn btree_index_key_list(columns: &Columns, spec: &crate::Index) -> String {
		spec.fields
			.iter()
			.map(|field| {
				if let Some(base) = field.strip_suffix(".*")
					&& let Some((_, col_type)) = columns.0.iter().find(|(n, _)| n == base)
					&& matches!(col_type, ColumnType::Array | ColumnType::Object)
				{
					let esc = Self::escape_field(base.to_string());
					return format!("((CAST({esc} AS CHAR(191) ARRAY)))");
				}

				let escaped = Self::escape_field(field.clone());
				let needs_prefix = columns
					.0
					.iter()
					.find(|(n, _)| n == field)
					.is_some_and(|(_, t)| matches!(t, ColumnType::String));
				if needs_prefix {
					format!("{escaped}(191)")
				} else {
					escaped
				}
			})
			.collect::<Vec<_>>()
			.join(", ")
	}
}

// --------------------------------------------------
// MariaDB
// --------------------------------------------------

pub(crate) struct MariaDBDialect();

impl Dialect for MariaDBDialect {
	fn escape_field(field: String) -> String {
		format!("`{field}`")
	}
}

impl MariaDBDialect {
	/// Escaped identifiers for each non-id column
	pub(crate) fn escaped_columns(columns: &Columns) -> Vec<String> {
		columns.0.iter().map(|(name, _)| Self::escape_field(name.clone())).collect()
	}

	/// Constructs the `(column list, placeholder list)` for a `INSERT` statement
	pub(crate) fn create_clause(columns: &Columns) -> (String, String) {
		let column_list = columns
			.0
			.iter()
			.map(|(name, _)| Self::escape_field(name.clone()))
			.collect::<Vec<String>>()
			.join(", ");
		let placeholders = (0..columns.0.len()).map(|_| "?").collect::<Vec<_>>().join(", ");
		(column_list, placeholders)
	}

	/// Constructs the `SET` clause for a `UPDATE` statement.
	pub(crate) fn update_clause(columns: &Columns) -> String {
		columns
			.0
			.iter()
			.map(|(name, _)| format!("{} = ?", Self::escape_field(name.clone())))
			.collect::<Vec<_>>()
			.join(", ")
	}

	/// Constructs the WHERE clause for [S]can tests
	pub fn filter_clause(scan: &Scan) -> Result<String> {
		if let Some(ref c) = scan.condition {
			if let Some(ref c) = c.mysql {
				return Ok(format!("WHERE {c}"));
			} else {
				bail!(NOT_SUPPORTED_ERROR);
			}
		}
		Ok(String::new())
	}

	/// Constructs the ORDER BY clause for [S]can tests
	pub fn order_by_clause(scan: &Scan) -> Result<String> {
		match &scan.order_by {
			None => Ok(String::new()),
			Some(o) => match &o.mysql {
				Some(s) if !s.is_empty() => Ok(format!("ORDER BY {s}")),
				_ => bail!(NOT_SUPPORTED_ERROR),
			},
		}
	}

	/// B-tree index key list; unlike MySQL 8 `CAST(… AS … ARRAY)` multi-valued indexes, MariaDB uses a functional `CAST` to `CHAR` for `tags.*` JSON wildcard specs.
	pub(crate) fn btree_index_key_list(columns: &Columns, spec: &crate::Index) -> String {
		spec.fields
			.iter()
			.map(|field| {
				if let Some(base) = field.strip_suffix(".*")
					&& let Some((_, col_type)) = columns.0.iter().find(|(n, _)| n == base)
					&& matches!(col_type, ColumnType::Array | ColumnType::Object)
				{
					let esc = Self::escape_field(base.to_string());
					return format!("((CAST({esc} AS CHAR(191))))");
				}

				let escaped = Self::escape_field(field.clone());
				let needs_prefix = columns
					.0
					.iter()
					.find(|(n, _)| n == field)
					.is_some_and(|(_, t)| matches!(t, ColumnType::String));
				if needs_prefix {
					format!("{escaped}(191)")
				} else {
					escaped
				}
			})
			.collect::<Vec<_>>()
			.join(", ")
	}
}

// --------------------------------------------------
// Neo4j
// --------------------------------------------------

pub(crate) struct Neo4jDialect();

impl Dialect for Neo4jDialect {}

impl Neo4jDialect {
	/// Constructs the WHERE clause for [S]can tests
	pub fn filter_clause(scan: &Scan) -> Result<String> {
		if let Some(ref c) = scan.condition {
			if let Some(ref c) = c.neo4j {
				if let Some(index) = &scan.with_index
					&& let Some(kind) = &index.index_type
					&& kind == "fulltext"
				{
					return Ok(c.to_string());
				} else {
					return Ok(format!("WHERE {c}"));
				}
			} else {
				bail!(NOT_SUPPORTED_ERROR);
			}
		}
		Ok(String::new())
	}

	/// Constructs the ORDER BY clause for [S]can tests
	pub fn order_by_clause(scan: &Scan) -> Result<String> {
		match &scan.order_by {
			None => Ok(String::new()),
			Some(o) => match &o.neo4j {
				Some(s) if !s.is_empty() => Ok(format!("ORDER BY {s}")),
				_ => bail!(NOT_SUPPORTED_ERROR),
			},
		}
	}
}

// --------------------------------------------------
// SurrealDB
// --------------------------------------------------

pub(crate) struct SurrealDBDialect();

impl Dialect for SurrealDBDialect {}

impl SurrealDBDialect {
	/// Constructs the WHERE clause for [S]can tests
	pub fn filter_clause(scan: &Scan) -> Result<String> {
		if let Some(ref c) = scan.condition {
			if let Some(ref c) = c.surrealdb {
				return Ok(format!("WHERE {c}"));
			} else {
				bail!(NOT_SUPPORTED_ERROR);
			}
		}
		Ok(String::new())
	}

	/// The fields a scan adds to its projection, each after a comma; empty for none.
	pub fn extra_fields(scan: &Scan) -> String {
		match scan.extra_fields.as_ref().and_then(|f| f.surrealdb.as_deref()) {
			Some(fields) if !fields.trim().is_empty() => format!(", {fields}"),
			_ => String::new(),
		}
	}

	/// Constructs the ORDER BY clause for [S]can tests
	pub fn order_by_clause(scan: &Scan) -> Result<String> {
		match &scan.order_by {
			None => Ok(String::new()),
			Some(o) => match &o.surrealdb {
				Some(s) if !s.is_empty() => Ok(format!("ORDER BY {s}")),
				_ => bail!(NOT_SUPPORTED_ERROR),
			},
		}
	}
}

// --------------------------------------------------
// ArangoDB
// --------------------------------------------------

pub(crate) struct ArangoDBDialect();

impl Dialect for ArangoDBDialect {}

impl ArangoDBDialect {
	/// Bench `tags.*` denotes an array-element index. ArangoDB writes the same
	/// thing as `tags[*]`, which makes a persistent index store one entry per
	/// array element; `items.*.sku` likewise becomes `items[*].sku`. Plain
	/// fields pass through unchanged.
	pub(crate) fn index_fields(spec: &crate::Index) -> Vec<String> {
		spec.fields
			.iter()
			.map(|f| {
				let mut path = String::with_capacity(f.len() + 2);
				for (i, part) in f.split('.').enumerate() {
					if part == "*" {
						path.push_str("[*]");
					} else {
						if i > 0 {
							path.push('.');
						}
						path.push_str(part);
					}
				}
				path
			})
			.collect()
	}

	/// Constructs the WHERE clause for [S]can tests
	pub fn filter_clause(scan: &Scan) -> Result<String> {
		if let Some(ref c) = scan.condition {
			if let Some(ref c) = c.arangodb {
				return Ok(format!("FILTER {c}"));
			} else {
				bail!(NOT_SUPPORTED_ERROR);
			}
		}
		Ok(String::new())
	}

	/// Constructs the ORDER BY clause for [S]can tests
	pub fn sort_clause(scan: &Scan) -> Result<String> {
		match &scan.order_by {
			None => Ok(String::new()),
			Some(o) => match &o.arangodb {
				Some(s) if !s.is_empty() => Ok(format!("SORT {s}")),
				_ => bail!(NOT_SUPPORTED_ERROR),
			},
		}
	}
}

// --------------------------------------------------
// MongoDB
// --------------------------------------------------

pub(crate) struct MongoDBDialect();

#[cfg(feature = "mongodb")]
impl Dialect for MongoDBDialect {}

#[cfg(feature = "mongodb")]
impl MongoDBDialect {
	/// Bench `tags.*` denotes an array-element index; MongoDB has no Surreal-style
	/// path syntax and would treat `*` as a literal sub-field, building a dead index
	/// on a path no document has. The `.*` suffix is itself the array/object signal
	/// in the bench schema, so strip it: the key then targets the field directly,
	/// which MongoDB auto-promotes to a multikey index.
	pub(crate) fn index_key_list(spec: &crate::Index) -> Vec<String> {
		spec.fields.iter().map(|f| f.strip_suffix(".*").unwrap_or(f).to_string()).collect()
	}

	/// Constructs the filter document for [S]scan tests
	pub fn filter_clause(scan: &Scan) -> Result<Document> {
		if let Some(ref c) = scan.condition {
			if let Some(ref c) = c.mongodb {
				return Ok(to_document(c)?);
			} else {
				bail!(NOT_SUPPORTED_ERROR);
			}
		}
		Ok(doc! {})
	}

	/// Constructs the ORDER BY clause for [S]can tests
	pub fn sort_document(scan: &Scan) -> Result<Option<Document>> {
		match &scan.order_by {
			None => Ok(None),
			Some(o) => match &o.mongodb {
				Some(v) => Ok(Some(to_document(v)?)),
				_ => bail!(NOT_SUPPORTED_ERROR),
			},
		}
	}
}

#[cfg(all(test, feature = "mongodb"))]
mod mongodb_tests {
	use super::*;
	use crate::Index;

	fn index(fields: &[&str]) -> Index {
		Index {
			name: None,
			indexed_only: false,
			skip: false,
			fields: fields.iter().map(|s| s.to_string()).collect(),
			unique: None,
			index_type: None,
		}
	}

	#[test]
	fn strips_array_element_suffix() {
		// `tags.*` is Surreal index syntax; the MongoDB key must target the
		// `tags` array itself so it auto-promotes to a multikey index.
		let keys = MongoDBDialect::index_key_list(&index(&["tags.*", "created_at"]));
		assert_eq!(keys, vec!["tags".to_string(), "created_at".to_string()]);
	}

	#[test]
	fn leaves_plain_fields_untouched() {
		let keys = MongoDBDialect::index_key_list(&index(&["status", "created_at"]));
		assert_eq!(keys, vec!["status".to_string(), "created_at".to_string()]);
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::Index;

	fn columns() -> Columns {
		Columns(vec![
			("tags".to_string(), ColumnType::Array),
			("created_at".to_string(), ColumnType::DateTime),
		])
	}

	fn index(fields: &[&str]) -> Index {
		Index {
			name: None,
			indexed_only: false,
			skip: false,
			fields: fields.iter().map(|s| s.to_string()).collect(),
			unique: None,
			index_type: None,
		}
	}

	#[test]
	fn postgres_gin_containment_selects_only_jsonb_array_column() {
		// `tags.*` filters with `@>`, which needs GIN; the companion ordering
		// column `created_at` cannot live in a GIN index and is dropped.
		let cols = columns();
		let spec = index(&["tags.*", "created_at"]);
		assert_eq!(PostgresDialect::gin_containment_columns(&cols, &spec), vec!["\"tags\""]);
	}

	#[test]
	fn postgres_gin_containment_empty_without_wildcard() {
		// A plain composite btree spec has no array-containment column.
		let cols = columns();
		let spec = index(&["created_at"]);
		assert!(PostgresDialect::gin_containment_columns(&cols, &spec).is_empty());
	}

	#[test]
	fn postgres_btree_key_list_still_collapses_wildcard_to_bare_column() {
		// The btree path (used when no GIN column is present) is unchanged.
		let cols = columns();
		let spec = index(&["tags.*", "created_at"]);
		assert_eq!(PostgresDialect::btree_index_key_list(&cols, &spec), "\"tags\", \"created_at\"");
	}

	#[test]
	fn arangodb_index_fields_expand_array_elements() {
		// `tags.*` must become `tags[*]`, or ArangoDB indexes the whole array
		// as one value and `'x' IN r.tags[*]` cannot use the index.
		let spec = index(&["tags.*", "created_at"]);
		assert_eq!(ArangoDBDialect::index_fields(&spec), vec!["tags[*]", "created_at"]);
	}

	#[test]
	fn arangodb_index_fields_leave_plain_fields_untouched() {
		let spec = index(&["status", "created_at"]);
		assert_eq!(ArangoDBDialect::index_fields(&spec), vec!["status", "created_at"]);
	}

	#[test]
	fn arangodb_index_fields_expand_inner_array_elements() {
		// A wildcard mid-path expands in place, so the index reads `sku` of
		// every element rather than a literal `*` attribute.
		let spec = index(&["items.*.sku", "geo.code"]);
		assert_eq!(ArangoDBDialect::index_fields(&spec), vec!["items[*].sku", "geo.code"]);
	}
}
