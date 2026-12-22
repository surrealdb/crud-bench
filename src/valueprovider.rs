use crate::value::BenchValue;
use anyhow::{Result, anyhow, bail};
use chrono::{TimeZone, Utc};
use log::debug;
use rand::RngExt as RandGen;
use rand::SeedableRng;
use rand::prelude::SmallRng;
use rust_decimal::Decimal;
use serde_json::{Map, Number, Value};
use std::collections::BTreeMap;
use std::fmt::{Debug, Display};
use std::fs::File;
use std::hash::Hasher;
use std::io::{BufReader, Read};
use std::ops::Range;
use std::str::FromStr;
use std::sync::Arc;
use uuid::Uuid;

/// Which derivation stream a generated payload belongs to.
///
/// A seeded provider salts each stream differently so they stay independent.
/// The create and update phases both write every sample, and salting them apart
/// means updates write genuinely different content rather than rewriting
/// identical bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ValueStream {
	/// Payloads written by the create phase.
	Create,
	/// Payloads written by the update phase. Scans run after the update phase,
	/// so this is the content a scan actually observes — and therefore the
	/// stream vector-search ground truth has to be derived from.
	Update,
	/// Query vectors for vector search. Never inserted, so a query set drawn
	/// from this stream is disjoint from the corpus by construction.
	Query,
}

impl ValueStream {
	/// Per-stream salt. Distinct arbitrary constants; the values carry no
	/// meaning beyond being unrelated to one another and to [`SAMPLE_ODD`].
	const fn salt(self) -> u64 {
		match self {
			ValueStream::Create => 0x243F_6A88_85A3_08D3,
			ValueStream::Update => 0xB7E1_5162_8AED_2A6B,
			ValueStream::Query => 0xC13F_A9A9_02A6_328E,
		}
	}
}

/// Odd multiplier spreading consecutive sample indices before mixing.
const SAMPLE_ODD: u64 = 0x9E37_79B9_7F4A_7C15;

/// Derive the RNG seed for one sample of one stream.
///
/// SplitMix64's finalisation step decorrelates neighbouring sample indices, so
/// sample `n` and sample `n + 1` do not produce visibly related payloads.
fn sample_seed(seed: u64, stream: ValueStream, n: u32) -> u64 {
	let mut z = seed ^ stream.salt() ^ (n as u64).wrapping_mul(SAMPLE_ODD);
	z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
	z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
	z ^ (z >> 31)
}

/// Generates synthetic [`BenchValue`] payloads from a JSON template authored in
/// `bench.toml`. The template is parsed once into a [`ValueGenerator`] tree and
/// each call to [`Self::generate_value`] produces a fresh randomised
/// [`BenchValue`] following the schema.
///
/// A provider carrying a corpus seed (see [`Self::with_seed`]) can additionally
/// produce the payload for a given sample index as a pure function of that
/// seed, so the same index yields the same row in every client, every run and
/// every engine. Vector-search ground truth depends on that property: it lets
/// the corpus be reconstructed for scoring without reading a single row back.
pub(crate) struct ValueProvider {
	generator: ValueGenerator,
	rng: SmallRng,
	columns: Columns,
	seed: Option<u64>,
}

impl ValueProvider {
	/// Compile a [`ValueProvider`] from the JSON form of the configured value
	/// template.
	pub(crate) fn new(json: &str) -> Result<Self> {
		// Decode the JSON string
		let val = serde_json::from_str(json)?;
		debug!("Value template: {val:#}");
		// Compile a value generator
		let generator = ValueGenerator::new(val)?;
		// Identify the top-level columns for column-oriented backends
		let columns = Columns::new(&generator)?;
		Ok(Self {
			generator,
			columns,
			rng: rand::make_rng(),
			seed: None,
		})
	}

	/// Attach a corpus seed, making [`Self::generate_value_for`] deterministic.
	///
	/// Cluster centres are re-drawn from the seed as well, so two seeds give two
	/// genuinely different datasets rather than the same clusters populated
	/// differently.
	pub(crate) fn with_seed(mut self, seed: u64) -> Self {
		self.seed = Some(seed);
		self.generator.reseed_clusters(seed);
		self
	}

	/// The corpus seed, when this provider was built with one.
	pub(crate) fn seed(&self) -> Option<u64> {
		self.seed
	}

	/// Returns the schema's columns in their declared order.
	pub(crate) fn columns(&self) -> Columns {
		self.columns.clone()
	}

	/// Produce a single randomised [`BenchValue`] payload.
	pub(crate) fn generate_value(&mut self) -> BenchValue {
		self.generator.generate(&mut self.rng, None)
	}

	/// Produce the payload for sample `n` of `stream`.
	///
	/// With a corpus seed this is a pure function of `(seed, stream, n)`.
	/// Without one it draws from the provider's own stream and behaves exactly
	/// like [`Self::generate_value`], which keeps unseeded runs — every
	/// non-vector config — byte-for-byte unchanged.
	///
	/// A `vector_file:` column takes row `n` of its file either way, in both
	/// streams, so the update phase rewrites each row's vector unchanged.
	pub(crate) fn generate_value_for(&mut self, stream: ValueStream, n: u32) -> BenchValue {
		let row = Some(n as usize);
		match self.seed {
			Some(seed) => {
				let mut rng = SmallRng::seed_from_u64(sample_seed(seed, stream, n));
				self.generator.generate(&mut rng, row)
			}
			None => self.generator.generate(&mut self.rng, row),
		}
	}

	/// Generate `count` standalone vectors shaped like the schema's `field`
	/// column, drawn deterministically from `seed`.
	///
	/// Queries come from the same generator as the corpus, so they follow the
	/// corpus distribution by construction rather than by a parallel
	/// implementation that could drift from it. Each query is seeded on its own
	/// index, so raising `count` extends the set instead of reshuffling it.
	///
	/// A `vector_file:` column ignores `seed` and takes query `i` from row
	/// `rows - 1 - i`, counting back from the end of the file, so the queries
	/// stay disjoint from a corpus that leaves `count` rows unused.
	pub(crate) fn generate_vectors(
		&self,
		field: &str,
		count: usize,
		seed: u64,
	) -> Result<Vec<Vec<f32>>> {
		let generator = self.vector_generator(field)?;
		let file_rows = match generator {
			ValueGenerator::FileVector {
				data,
				..
			} => {
				if count > data.rows {
					bail!(
						"field {field:?} asks for {count} queries, but its file holds {} rows",
						data.rows
					);
				}
				Some(data.rows)
			}
			_ => None,
		};
		let mut out = Vec::with_capacity(count);
		for i in 0..count {
			let mut rng = SmallRng::seed_from_u64(sample_seed(seed, ValueStream::Query, i as u32));
			match generator.generate(&mut rng, file_rows.map(|rows| rows - 1 - i)) {
				BenchValue::FloatVector(v) => out.push(v),
				_ => bail!("field {field:?} did not generate a vector"),
			}
		}
		Ok(out)
	}

	/// The fewest rows held by any `vector_file:` generator anywhere in the
	/// template, or `None` when the template reads no file. The corpus takes
	/// row `n` of every file for sample `n`, so each must hold every sample.
	pub(crate) fn vector_file_rows(&self) -> Option<usize> {
		self.generator.min_file_rows()
	}

	/// The rows held by the file behind the top-level vector column `field`,
	/// or `None` when it is a generated vector column. Its queries come from
	/// the end of that file, and must stay clear of the corpus rows. An error
	/// when `field` is not a top-level vector column at all.
	pub(crate) fn vector_file_rows_for(&self, field: &str) -> Result<Option<usize>> {
		Ok(match self.vector_generator(field)? {
			ValueGenerator::FileVector {
				data,
			} => Some(data.rows),
			_ => None,
		})
	}

	/// The widest value a top-level decimal column can generate, as
	/// `(significant digits, scale)`, or `None` when the column is not a
	/// decimal column with a known bound.
	///
	/// A `decimal:a..b` range has none: it draws through f64, so a value can
	/// carry the seventeen or so digits of an arbitrary double.
	pub(crate) fn decimal_shape(&self, field: &str) -> Option<(u32, u32)> {
		let ValueGenerator::Object(fields) = &self.generator else {
			return None;
		};
		match &fields.iter().find(|(name, _)| name == field)?.1 {
			// `Decimal::new(v, 4)` with `v < 10^10`.
			ValueGenerator::Decimal => Some((10, 4)),
			ValueGenerator::DecimalEnum(values) => {
				values.iter().map(decimal_shape).reduce(|a, b| (a.0.max(b.0), a.1.max(b.1)))
			}
			_ => None,
		}
	}

	/// The path and content digest of every `vector_file:` generator, in
	/// template order, or an empty string when the template reads no file.
	///
	/// The template names a file only by its path, so anything that identifies
	/// the corpus by the template — the split-run manifest, the result's
	/// template digest, the ground-truth cache — also takes this, and a file
	/// replaced under the same path is a different corpus.
	pub(crate) fn vector_file_digests(&self) -> String {
		let mut out = String::new();
		self.generator.file_digests(&mut out);
		out
	}

	/// Locate the generator for a top-level `vector:<dim>` column.
	fn vector_generator(&self, field: &str) -> Result<&ValueGenerator> {
		let ValueGenerator::Object(fields) = &self.generator else {
			bail!("value template must be an object");
		};
		let Some((_, generator)) = fields.iter().find(|(name, _)| name == field) else {
			bail!("field {field:?} is not present in the value template");
		};
		match generator {
			ValueGenerator::Vector {
				..
			}
			| ValueGenerator::ClusteredVector {
				..
			}
			| ValueGenerator::FileVector {
				..
			} => Ok(generator),
			other => bail!(
				"field {field:?} is {other:?}, not a `vector:<dim>` or `vector_file:<path>` column"
			),
		}
	}
}

impl Clone for ValueProvider {
	fn clone(&self) -> Self {
		Self {
			generator: self.generator.clone(),
			rng: rand::make_rng(),
			columns: self.columns.clone(),
			seed: self.seed,
		}
	}
}

#[derive(Clone, Debug)]
enum ValueGenerator {
	Bool,
	String(Length<usize>),
	Text(Length<usize>),
	Words(Length<usize>, Vec<String>),
	/// A text of words drawn from a Zipf-distributed vocabulary, with planted
	/// terms at fixed document frequencies ([`Corpus`]).
	Corpus(Arc<Corpus>),
	Integer,
	Float,
	DateTime,
	Uuid,
	Decimal,
	Bytes(Length<usize>),
	// We use i32 for better compatibility across DBs
	IntegerRange(Range<i32>),
	// We use f32 by default for better compatibility across DBs
	FloatRange(Range<f32>),
	DecimalRange(Range<f64>),
	StringEnum(Vec<String>),
	IntegerEnum(Vec<Number>),
	FloatEnum(Vec<Number>),
	DecimalEnum(Vec<Decimal>),
	Array(Vec<ValueGenerator>),
	Object(Vec<(String, ValueGenerator)>),
	/// Fixed-dimension f32 vector with a per-component uniform distribution.
	/// Used by the vector-search benchmark.
	Vector {
		dim: usize,
		lo: f32,
		hi: f32,
	},
	/// Fixed-dimension f32 vector drawn from a mixture of clusters on the unit
	/// sphere: pick a centroid, add Gaussian noise, renormalise.
	///
	/// Uniform components (see [`ValueGenerator::Vector`]) give a corpus with no
	/// neighbourhood structure — in high dimensions every pair sits at roughly
	/// the same distance, so a query's true neighbours are conspicuous and any
	/// graph walks straight to them. Recall then reads 1.0 for every index and
	/// discriminates nothing. Clusters put many plausible near-neighbours at
	/// similar distances, which is what an approximate index actually has to
	/// get right, and what real embeddings look like.
	ClusteredVector {
		dim: usize,
		/// Shared cluster centres. Every row must land in the same structure
		/// regardless of which client generated it, so these are fixed for the
		/// provider rather than drawn per row.
		centroids: Arc<Vec<Vec<f32>>>,
		/// Noise length relative to a unit centroid.
		sigma: f32,
	},
	/// 2D geographic point `(lon, lat)` drawn uniformly from a bounding box.
	Point {
		lon: Range<f64>,
		lat: Range<f64>,
	},
	/// 2D geographic point `(lon, lat)` drawn from a mixture of Gaussian
	/// clusters in WGS84 degrees.
	ClusteredPoint {
		centroids: Arc<Vec<(f64, f64)>>,
		sigma: f64,
	},
	/// Fixed-dimension f32 vectors read from a file of real embeddings: sample
	/// `n` is the file's row `n`. Synthetic vectors cannot stand in for real
	/// embeddings everywhere; quantised indexes in particular can lose far more
	/// recall on one than on the other.
	FileVector {
		data: VectorFile,
	},
}

/// Default standard deviation (in degrees, ~55 km at the equator) when
/// `point:clustered:<n>` omits `<sigma>`.
const DEFAULT_POINT_CLUSTER_SIGMA: f64 = 0.5;

/// Draw `clusters` geographic cluster centres deterministically from `seed`.
fn point_cluster_centroids(clusters: usize, seed: u64) -> Vec<(f64, f64)> {
	let mut rng = SmallRng::seed_from_u64(seed);
	(0..clusters)
		.map(|_| {
			let lon = RandGen::random_range(&mut rng, -175.0_f64..175.0_f64);
			let lat = RandGen::random_range(&mut rng, -80.0_f64..80.0_f64);
			(lon, lat)
		})
		.collect()
}

/// The rows of a `vector_file:` column, loaded once and shared by every clone
/// of the provider.
#[derive(Clone)]
struct VectorFile {
	path: String,
	dim: usize,
	rows: usize,
	values: Arc<Vec<f32>>,
	/// XxHash64 of the whole file, header included.
	digest: u64,
}

impl Debug for VectorFile {
	// The derived form would print every component of every row.
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		write!(f, "VectorFile({:?}, {} x {})", self.path, self.rows, self.dim)
	}
}

impl VectorFile {
	/// Read a file in the `.fbin` layout used by big-ann-benchmarks: the row
	/// count and the dimension as little-endian `u32`s, then every row's `f32`
	/// components, little-endian, row after row.
	///
	/// Every component must be finite: a `NaN` would break the ordering the
	/// ground truth is ranked by.
	fn load(path: &str) -> Result<Self> {
		let context = |e: std::io::Error| anyhow!("vector file {path:?}: {e}");
		let file = File::open(path).map_err(context)?;
		let len = file.metadata().map_err(context)?.len();
		let mut reader = BufReader::with_capacity(1 << 20, file);
		let mut header = [0u8; 8];
		reader.read_exact(&mut header).map_err(context)?;
		let rows = u32::from_le_bytes(header[..4].try_into()?);
		let dim = u32::from_le_bytes(header[4..].try_into()?);
		if rows == 0 || dim == 0 {
			bail!("vector file {path:?} holds {rows} rows of dimension {dim}");
		}
		// Both factors fit in a `u32`, so their product fits in a `u64`; the
		// byte count after it may not.
		let components = rows as u64 * dim as u64;
		let Some(expected) = components.checked_mul(4).and_then(|b| b.checked_add(8)) else {
			bail!("vector file {path:?}: a header of {rows} rows x {dim} dimensions is too large");
		};
		if len != expected {
			bail!(
				"vector file {path:?} is {len} bytes, but a header of {rows} rows x {dim} dimensions needs {expected}"
			);
		}
		let (Ok(rows), Ok(dim), Ok(components)) =
			(usize::try_from(rows), usize::try_from(dim), usize::try_from(components))
		else {
			bail!("vector file {path:?} is too large for this platform");
		};
		let mut digest = twox_hash::XxHash64::with_seed(0);
		digest.write(&header);
		let mut values = Vec::with_capacity(components);
		let mut chunk = vec![0u8; dim * 4];
		for r in 0..rows {
			reader.read_exact(&mut chunk).map_err(context)?;
			digest.write(&chunk);
			for (c, b) in chunk.as_chunks::<4>().0.iter().enumerate() {
				let v = f32::from_le_bytes(*b);
				if !v.is_finite() {
					bail!("vector file {path:?}: row {r}, component {c} is {v}");
				}
				values.push(v);
			}
		}
		Ok(Self {
			path: path.to_string(),
			dim,
			rows,
			values: Arc::new(values),
			digest: digest.finish(),
		})
	}

	/// Row `n` of the file. Callers check `n` against the row count first; the
	/// modulo only keeps an unchecked caller from panicking.
	fn row(&self, n: usize) -> Vec<f32> {
		let start = (n % self.rows) * self.dim;
		self.values[start..start + self.dim].to_vec()
	}
}

/// Cluster spread when `vector:<dim>:clustered:<n>` omits it.
///
/// At 0.35 a point sits well inside its own cluster while the cluster still has
/// real internal spread, so a query has many same-cluster candidates to confuse
/// an index without the clusters bleeding into one another.
const DEFAULT_CLUSTER_SIGMA: f32 = 0.35;

/// Seed for cluster centres before a corpus seed is attached.
const DEFAULT_CENTROID_SEED: u64 = 0x5EED_C0DE_CE47_401D;

/// Draw `clusters` unit-length centres, deterministically from `seed`.
///
/// Gaussian components normalised to length 1 give directions spread evenly over
/// the sphere; sampling components uniformly would bunch them toward the corners
/// of the cube instead.
fn cluster_centroids(dim: usize, clusters: usize, seed: u64) -> Vec<Vec<f32>> {
	let mut rng = SmallRng::seed_from_u64(seed);
	(0..clusters)
		.map(|_| {
			let mut v: Vec<f32> = (0..dim).map(|_| standard_normal(&mut rng)).collect();
			normalise(&mut v);
			v
		})
		.collect()
}

/// One draw from N(0, 1) by the Box-Muller transform.
fn standard_normal(rng: &mut SmallRng) -> f32 {
	// `u1` must exclude 0 or `ln` diverges.
	let u1: f32 = RandGen::random_range(rng, f32::EPSILON..1.0);
	let u2: f32 = RandGen::random_range(rng, 0.0..1.0);
	(-2.0 * u1.ln()).sqrt() * (std::f32::consts::TAU * u2).cos()
}

/// Scale a vector to unit length, leaving an all-zero vector untouched.
fn normalise(v: &mut [f32]) {
	let norm = v.iter().map(|x| x * x).sum::<f32>().sqrt();
	if norm > 0.0 {
		for x in v.iter_mut() {
			*x /= norm;
		}
	}
}

const CHARSET: &[u8; 62] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";

fn string(rng: &mut SmallRng, size: usize) -> String {
	(0..size)
		.map(|_| {
			let idx = RandGen::random_range(&mut *rng, 0..CHARSET.len());
			CHARSET[idx] as char
		})
		.collect()
}

fn string_range(rng: &mut SmallRng, range: Range<usize>) -> String {
	let l = RandGen::random_range(rng, range);
	string(rng, l)
}

fn text(rng: &mut SmallRng, size: usize) -> String {
	let mut l = 0;
	let mut words = Vec::with_capacity(size / 5);
	let mut i = 0;
	while l < size {
		let w = string_range(rng, 2..10);
		l += w.len();
		words.push(w);
		l += i;
		// We ignore the first whitespace, but not the following ones
		i = 1;
	}
	words.join(" ")
}

fn text_range(rng: &mut SmallRng, range: Range<usize>) -> String {
	let l = RandGen::random_range(rng, range);
	text(rng, l)
}

/// The syllables vocabulary words are built from: a consonant and a vowel each.
const SYLLABLES: [&str; 70] = [
	"ba", "be", "bi", "bo", "bu", "da", "de", "di", "do", "du", "fa", "fe", "fi", "fo", "fu", "ga",
	"ge", "gi", "go", "gu", "ka", "ke", "ki", "ko", "ku", "la", "le", "li", "lo", "lu", "ma", "me",
	"mi", "mo", "mu", "na", "ne", "ni", "no", "nu", "pa", "pe", "pi", "po", "pu", "ra", "re", "ri",
	"ro", "ru", "sa", "se", "si", "so", "su", "ta", "te", "ti", "to", "tu", "va", "ve", "vi", "vo",
	"vu", "za", "ze", "zi", "zo", "zu",
];

/// The vocabulary word of rank `rank`: its digits in base 70, at least two, each
/// spelled as a syllable. Distinct ranks spell distinct words.
fn vocabulary_word(rank: usize) -> String {
	let mut digits = Vec::new();
	let mut n = rank;
	loop {
		digits.push(n % SYLLABLES.len());
		n /= SYLLABLES.len();
		if n == 0 && digits.len() >= 2 {
			break;
		}
	}
	digits.iter().rev().map(|d| SYLLABLES[*d]).collect()
}

/// A text corpus: each document holds `words` words drawn from `vocabulary`,
/// rank `r` (from 1) with probability proportional to `1 / r^exponent`, so a
/// few words are carried by nearly every document and most by few. Each
/// `planted` term is then placed in a document with its given probability,
/// one to three times, inserted at random positions: the document
/// frequency a query term has is set by the configuration, not left to the
/// draw.
///
/// `corpus:WORDS;VOCABULARY;EXPONENT;term@probability,...`, for example
/// `corpus:100;20000;1.0;kolvak@0.92,trimbol@0.6,quorlat@0.07,vexin@0.006`.
/// `WORDS` is a word count, or a range of them (`80..120`). The planted terms
/// are optional; none may spell a vocabulary word.
#[derive(Debug)]
struct Corpus {
	words: Length<usize>,
	vocabulary: Vec<String>,
	/// The cumulative probability of each rank, the last 1.0.
	cumulative: Vec<f64>,
	planted: Vec<(String, f64)>,
}

impl Corpus {
	fn parse(spec: &str) -> Result<Self> {
		let parts: Vec<&str> = spec.split(';').collect();
		if !(3..=4).contains(&parts.len()) {
			bail!(
				"corpus format is corpus:WORDS;VOCABULARY;EXPONENT[;term@probability,...], got `corpus:{spec}`"
			);
		}
		let words = Length::new(parts[0])?;
		let size: usize =
			parts[1].parse().map_err(|e| anyhow!("corpus vocabulary size `{}`: {e}", parts[1]))?;
		if size == 0 {
			bail!("corpus vocabulary size must be at least 1");
		}
		let exponent: f64 =
			parts[2].parse().map_err(|e| anyhow!("corpus exponent `{}`: {e}", parts[2]))?;
		if !exponent.is_finite() || exponent < 0.0 {
			bail!("corpus exponent must be a finite number of at least 0, got {exponent}");
		}
		let vocabulary: Vec<String> = (0..size).map(vocabulary_word).collect();
		let weights: Vec<f64> = (1..=size).map(|rank| (rank as f64).powf(-exponent)).collect();
		let total: f64 = weights.iter().sum();
		let mut running = 0.0;
		let mut cumulative: Vec<f64> = weights
			.iter()
			.map(|weight| {
				running += weight / total;
				running
			})
			.collect();
		if let Some(last) = cumulative.last_mut() {
			*last = 1.0;
		}
		let mut planted = Vec::new();
		if let Some(terms) = parts.get(3).filter(|terms| !terms.is_empty()) {
			for term in terms.split(',') {
				let Some((word, probability)) = term.split_once('@') else {
					bail!("corpus planted term `{term}` needs a probability: term@0.5");
				};
				let probability: f64 = probability
					.parse()
					.map_err(|e| anyhow!("corpus planted term `{term}`: {e}"))?;
				if !(0.0..=1.0).contains(&probability) {
					bail!("corpus planted term `{term}`: the probability must be in 0..=1");
				}
				if word.is_empty() || word.contains(char::is_whitespace) {
					bail!("corpus planted term `{term}` must be one word");
				}
				// A planted word the vocabulary also draws would carry more documents than its
				// probability says.
				if vocabulary.iter().any(|w| w == word) {
					bail!("corpus planted term `{word}` spells a vocabulary word; choose another");
				}
				planted.push((word.to_string(), probability));
			}
		}
		Ok(Self {
			words,
			vocabulary,
			cumulative,
			planted,
		})
	}

	fn generate(&self, rng: &mut SmallRng) -> String {
		let count = match &self.words {
			Length::Range(r) => rng.random_range(r.clone()),
			Length::Fixed(n) => *n,
		};
		let mut words: Vec<&str> = (0..count)
			.map(|_| {
				let draw: f64 = rng.random_range(0.0..1.0);
				let rank = self.cumulative.partition_point(|c| *c <= draw);
				self.vocabulary[rank.min(self.vocabulary.len() - 1)].as_str()
			})
			.collect();
		// Inserted rather than written over a word, so one planted term never removes another.
		for (word, probability) in &self.planted {
			if rng.random_range(0.0..1.0) < *probability {
				for _ in 0..rng.random_range(1..=3usize) {
					let at = rng.random_range(0..=words.len());
					words.insert(at, word);
				}
			}
		}
		words.join(" ")
	}
}

fn words(rng: &mut SmallRng, size: usize, dictionary: &[String]) -> String {
	let mut l = 0;
	let mut words = Vec::with_capacity(size / 5);
	let mut i = 0;
	while l < size {
		let w = dictionary[rng.random_range(0..dictionary.len())].as_str();
		l += w.len();
		words.push(w);
		l += i;
		// We ignore the first whitespace, but not the following ones
		i = 1;
	}
	words.join(" ")
}

fn words_range(rng: &mut SmallRng, range: Range<usize>, dictionary: &[String]) -> String {
	let l = rng.random_range(range);
	words(rng, l, dictionary)
}

fn bytes(rng: &mut SmallRng, size: usize) -> Vec<u8> {
	let mut buf = vec![0u8; size];
	for byte in buf.iter_mut() {
		*byte = RandGen::random_range(&mut *rng, 0u32..256u32) as u8;
	}
	buf
}

fn bytes_range(rng: &mut SmallRng, range: Range<usize>) -> Vec<u8> {
	let l = RandGen::random_range(rng, range);
	bytes(rng, l)
}

impl ValueGenerator {
	/// The fewest rows held by any `vector_file:` generator in this subtree.
	fn min_file_rows(&self) -> Option<usize> {
		match self {
			ValueGenerator::FileVector {
				data,
			} => Some(data.rows),
			ValueGenerator::Array(items) => items.iter().filter_map(Self::min_file_rows).min(),
			ValueGenerator::Object(fields) => {
				fields.iter().filter_map(|(_, g)| g.min_file_rows()).min()
			}
			_ => None,
		}
	}

	/// Append the path and digest of every `vector_file:` generator in this
	/// subtree to `out`.
	fn file_digests(&self, out: &mut String) {
		match self {
			ValueGenerator::FileVector {
				data,
			} => out.push_str(&format!("\u{1f}{}\u{1f}{:016x}", data.path, data.digest)),
			ValueGenerator::Array(items) => {
				for g in items {
					g.file_digests(out);
				}
			}
			ValueGenerator::Object(fields) => {
				for (_, g) in fields {
					g.file_digests(out);
				}
			}
			_ => {}
		}
	}

	/// Re-draw cluster centres from the corpus seed, in place, throughout the
	/// template tree.
	fn reseed_clusters(&mut self, seed: u64) {
		match self {
			ValueGenerator::ClusteredVector {
				dim,
				centroids,
				..
			} => {
				// Salted so the centres are not the same draw as sample 0 of any
				// stream, which would correlate the structure with a row.
				let clusters = centroids.len();
				*centroids =
					Arc::new(cluster_centroids(*dim, clusters, seed ^ DEFAULT_CENTROID_SEED));
			}
			ValueGenerator::ClusteredPoint {
				centroids,
				..
			} => {
				let clusters = centroids.len();
				*centroids =
					Arc::new(point_cluster_centroids(clusters, seed ^ DEFAULT_CENTROID_SEED));
			}
			ValueGenerator::Array(items) => {
				for g in items {
					g.reseed_clusters(seed);
				}
			}
			ValueGenerator::Object(fields) => {
				for (_, g) in fields {
					g.reseed_clusters(seed);
				}
			}
			_ => {}
		}
	}

	fn new(value: Value) -> Result<Self> {
		match value {
			Value::Null => bail!("Unsupported type: Null"),
			Value::Bool(_) => bail!("Unsupported type: Bool"),
			Value::Number(_) => bail!("Unsupported type: Number"),
			Value::String(s) => Self::new_string(s),
			Value::Array(a) => Self::new_array(a),
			Value::Object(o) => Self::new_object(o),
		}
	}

	fn new_string(s: String) -> Result<Self> {
		// A path keeps its case, so this is matched before the rest is
		// lowercased. The tag itself is matched in any case, as every other is.
		if let Some((tag, path)) = s.split_once(':')
			&& tag.eq_ignore_ascii_case("vector_file")
		{
			if path.is_empty() {
				bail!("`vector_file:` needs a file path");
			}
			return Ok(Self::FileVector {
				data: VectorFile::load(path)?,
			});
		}
		let s = s.to_lowercase();
		let r = if let Some(i) = s.strip_prefix("string:") {
			Self::String(Length::new(i)?)
		} else if let Some(i) = s.strip_prefix("text:") {
			Self::Text(Length::new(i)?)
		} else if let Some(i) = s.strip_prefix("corpus:") {
			Self::Corpus(Arc::new(Corpus::parse(i)?))
		} else if let Some(i) = s.strip_prefix("words:") {
			// Parse format: "words:50;word1,word2,word3"
			let parts: Vec<&str> = i.splitn(2, ';').collect();
			if parts.len() != 2 {
				bail!(
					"Words format requires length and dictionary separated by semicolon: words:50;word1,word2"
				);
			}
			let length = Length::new(parts[0])?;
			let dictionary: Vec<String> = parts[1].split(',').map(|s| s.to_string()).collect();
			if dictionary.is_empty() {
				bail!("Words dictionary cannot be empty");
			}
			Self::Words(length, dictionary)
		} else if let Some(i) = s.strip_prefix("int:") {
			if let Length::Range(r) = Length::new(i)? {
				Self::IntegerRange(r)
			} else {
				bail!("Expected a range but got: {i}");
			}
		} else if let Some(i) = s.strip_prefix("float:") {
			if let Length::Range(r) = Length::new(i)? {
				Self::FloatRange(r)
			} else {
				bail!("Expected a range but got: {i}");
			}
		} else if let Some(i) = s.strip_prefix("decimal:") {
			if let Length::Range(r) = Length::<f64>::new(i)? {
				Self::DecimalRange(r)
			} else {
				bail!("Expected a range but got: {i}");
			}
		} else if let Some(i) = s.strip_prefix("bytes:") {
			Self::Bytes(Length::new(i)?)
		} else if let Some(rest) = s.strip_prefix("vector:") {
			// `vector:<dim>` (uniform [-1, 1]), `vector:<dim>:<lo>..<hi>`, or
			// `vector:<dim>:clustered:<clusters>[:<sigma>]`.
			let (dim_str, range) = match rest.split_once(':') {
				Some((d, r)) => (d, Some(r)),
				None => (rest, None),
			};
			let dim: usize = dim_str
				.parse()
				.map_err(|e| anyhow!("invalid vector dimension {dim_str:?}: {e}"))?;
			if dim == 0 {
				bail!("vector dimension must be > 0");
			}
			if let Some(spec) = range.and_then(|r| r.strip_prefix("clustered:")) {
				let (clusters_str, sigma_str) = match spec.split_once(':') {
					Some((c, g)) => (c, Some(g)),
					None => (spec, None),
				};
				let clusters: usize = clusters_str
					.parse()
					.map_err(|e| anyhow!("invalid cluster count {clusters_str:?}: {e}"))?;
				if clusters == 0 {
					bail!("vector cluster count must be > 0");
				}
				// Scaled by 1/sqrt(dim) so the default means the same spread at
				// any dimension: the noise vector's length is `sigma` relative
				// to a unit-length centroid, rather than growing with `dim`.
				let sigma: f32 = match sigma_str {
					Some(g) => g.parse().map_err(|e| anyhow!("invalid cluster sigma: {e}"))?,
					None => DEFAULT_CLUSTER_SIGMA,
				};
				// Also rejects NaN, which would silently poison every centroid.
				if !sigma.is_finite() || sigma <= 0.0 {
					bail!("vector cluster sigma must be a finite value > 0");
				}
				return Ok(Self::ClusteredVector {
					dim,
					sigma,
					centroids: Arc::new(cluster_centroids(dim, clusters, DEFAULT_CENTROID_SEED)),
				});
			}
			let (lo, hi) = if let Some(r) = range {
				let parts: Vec<&str> = r.split("..").collect();
				if parts.len() != 2 {
					bail!("vector range must be lo..hi, got {r:?}");
				}
				let lo: f32 = parts[0].parse().map_err(|e| anyhow!("vector lo: {e}"))?;
				let hi: f32 = parts[1].parse().map_err(|e| anyhow!("vector hi: {e}"))?;
				if hi <= lo {
					bail!("vector range hi must be greater than lo");
				}
				(lo, hi)
			} else {
				(-1.0_f32, 1.0_f32)
			};
			Self::Vector {
				dim,
				lo,
				hi,
			}
		} else if let Some(s) = s.strip_prefix("string_enum:") {
			let labels = s.split(",").map(|s| s.to_string()).collect();
			Self::StringEnum(labels)
		} else if let Some(s) = s.strip_prefix("int_enum:") {
			let split: Vec<&str> = s.split(",").collect();
			let mut numbers = Vec::with_capacity(split.len());
			for s in split {
				numbers.push(s.parse::<i32>()?.into());
			}
			Self::IntegerEnum(numbers)
		} else if let Some(s) = s.strip_prefix("float_enum:") {
			let split: Vec<&str> = s.split(",").collect();
			let mut numbers = Vec::with_capacity(split.len());
			for s in split {
				numbers.push(Number::from_f64(s.parse::<f32>()? as f64).unwrap());
			}
			Self::FloatEnum(numbers)
		} else if let Some(s) = s.strip_prefix("decimal_enum:") {
			let split: Vec<&str> = s.split(",").collect();
			let mut numbers = Vec::with_capacity(split.len());
			for s in split {
				numbers.push(
					Decimal::from_str(s.trim())
						.map_err(|e| anyhow!("invalid decimal {s:?}: {e}"))?,
				);
			}
			Self::DecimalEnum(numbers)
		} else if s.eq("point") {
			Self::Point {
				lon: -180.0..180.0,
				lat: -85.0..85.0,
			}
		} else if let Some(rest) = s.strip_prefix("point:") {
			if let Some(spec) = rest.strip_prefix("clustered:") {
				let (clusters_str, sigma_str) = match spec.split_once(':') {
					Some((c, g)) => (c, Some(g)),
					None => (spec, None),
				};
				let clusters: usize = clusters_str
					.parse()
					.map_err(|e| anyhow!("invalid point cluster count {clusters_str:?}: {e}"))?;
				if clusters == 0 {
					bail!("point cluster count must be > 0");
				}
				let sigma: f64 = match sigma_str {
					Some(g) => {
						g.parse().map_err(|e| anyhow!("invalid point cluster sigma: {e}"))?
					}
					None => DEFAULT_POINT_CLUSTER_SIGMA,
				};
				if !sigma.is_finite() || sigma <= 0.0 {
					bail!("point cluster sigma must be a finite value > 0");
				}
				Self::ClusteredPoint {
					centroids: Arc::new(point_cluster_centroids(clusters, DEFAULT_CENTROID_SEED)),
					sigma,
				}
			} else {
				let Some((lon_str, lat_str)) = rest.split_once(',') else {
					bail!(
						"point range must be 'point:<lon_lo>..<lon_hi>,<lat_lo>..<lat_hi>' or 'point:clustered:<n>[:<sigma>]', got {rest:?}"
					);
				};
				let Length::Range(lon) = Length::<f64>::new(lon_str)? else {
					bail!("expected longitude range <lo>..<hi>, got {lon_str:?}");
				};
				let Length::Range(lat) = Length::<f64>::new(lat_str)? else {
					bail!("expected latitude range <lo>..<hi>, got {lat_str:?}");
				};
				if !lon.start.is_finite()
					|| !lon.end.is_finite()
					|| lon.end <= lon.start
					|| lon.start < -180.0
					|| lon.end > 180.0
				{
					bail!("longitude range must satisfy -180 <= lo < hi <= 180, got {lon:?}");
				}
				if !lat.start.is_finite()
					|| !lat.end.is_finite()
					|| lat.end <= lat.start
					|| lat.start < -90.0
					|| lat.end > 90.0
				{
					bail!("latitude range must satisfy -90 <= lo < hi <= 90, got {lat:?}");
				}
				Self::Point {
					lon,
					lat,
				}
			}
		} else if s.eq("bool") {
			Self::Bool
		} else if s.eq("int") {
			Self::Integer
		} else if s.eq("float") {
			Self::Float
		} else if s.eq("decimal") {
			Self::Decimal
		} else if s.eq("datetime") {
			Self::DateTime
		} else if s.eq("uuid") {
			Self::Uuid
		} else {
			bail!("Unsupported type: {s}");
		};
		Ok(r)
	}

	fn new_array(a: Vec<Value>) -> Result<ValueGenerator> {
		let mut array = Vec::with_capacity(a.len());
		for v in a {
			array.push(ValueGenerator::new(v)?);
		}
		Ok(Self::Array(array))
	}

	fn new_object(o: Map<String, Value>) -> Result<ValueGenerator> {
		// BTreeMap sorts keys alphabetically; the column order should match
		// the JSON template's iteration order (which itself is alphabetical
		// from `serde_json::Map` once the template TOML is round-tripped).
		// Keep BTreeMap-equivalent ordering by sorting on insertion to remain
		// deterministic across runs and platforms.
		let mut tmp = BTreeMap::new();
		for (k, v) in o {
			tmp.insert(k, Self::new(v)?);
		}
		let map = tmp.into_iter().collect();
		Ok(Self::Object(map))
	}

	/// Generate one value. `row` is the sample index, which only a
	/// `vector_file:` column reads; it takes row 0 when there is none.
	fn generate(&self, rng: &mut SmallRng, row: Option<usize>) -> BenchValue {
		match self {
			ValueGenerator::Bool => {
				let v = RandGen::random_bool(&mut *rng, 0.5);
				BenchValue::Bool(v)
			}
			ValueGenerator::String(l) => {
				let val = match l {
					Length::Range(r) => string_range(rng, r.clone()),
					Length::Fixed(l) => string(rng, *l),
				};
				BenchValue::String(val)
			}
			ValueGenerator::Text(l) => {
				let val = match l {
					Length::Range(r) => text_range(rng, r.clone()),
					Length::Fixed(l) => text(rng, *l),
				};
				BenchValue::String(val)
			}
			ValueGenerator::Corpus(corpus) => BenchValue::String(corpus.generate(rng)),
			ValueGenerator::Words(l, dictionary) => {
				let val = match l {
					Length::Range(r) => words_range(rng, r.clone(), dictionary),
					Length::Fixed(l) => words(rng, *l, dictionary),
				};
				BenchValue::String(val)
			}
			ValueGenerator::Integer => {
				let v: i32 = RandGen::random_range(&mut *rng, i32::MIN..i32::MAX);
				BenchValue::Int(v as i64)
			}
			ValueGenerator::Float => {
				let v = RandGen::random_range(&mut *rng, f32::MIN..f32::MAX);
				BenchValue::Float(v as f64)
			}
			ValueGenerator::DateTime => {
				// Number of seconds from Epoch to 31/12/2030
				let s = RandGen::random_range(&mut *rng, 0..1_924_991_999i64);
				let dt = Utc
					.timestamp_opt(s, 0)
					.single()
					.unwrap_or_else(|| Utc.timestamp_opt(0, 0).unwrap());
				BenchValue::DateTime(dt)
			}
			ValueGenerator::Uuid => {
				// Drawn from the seeded RNG rather than `Uuid::new_v4`, which
				// takes its own entropy. A `uuid` field in a seeded template -
				// `config/vector.toml` has one - otherwise makes the corpus
				// differ between runs and between engines, which is exactly
				// what `seed` and the `corpus_seed` metadata promise it will
				// not do.
				let mut bytes = [0u8; 16];
				for chunk in bytes.chunks_mut(8) {
					let v: u64 = RandGen::random(&mut *rng);
					let n = chunk.len();
					chunk.copy_from_slice(&v.to_le_bytes()[..n]);
				}
				// RFC 4122: version 4 in the high nibble of byte 6, variant
				// `10` in the top bits of byte 8.
				bytes[6] = (bytes[6] & 0x0f) | 0x40;
				bytes[8] = (bytes[8] & 0x3f) | 0x80;
				BenchValue::Uuid(Uuid::from_bytes(bytes))
			}
			ValueGenerator::Decimal => {
				// Generate a 4-fractional-digit decimal in [0, 1_000_000) so
				// the value fits comfortably in `NUMERIC(38, 10)` and similar.
				let v: i64 = RandGen::random_range(&mut *rng, 0..10_000_000_000i64);
				let d = Decimal::new(v, 4);
				BenchValue::Decimal(d)
			}
			ValueGenerator::Bytes(l) => {
				let buf = match l {
					Length::Range(r) => bytes_range(rng, r.clone()),
					Length::Fixed(l) => bytes(rng, *l),
				};
				BenchValue::Bytes(buf)
			}
			ValueGenerator::IntegerRange(r) => {
				let v: i32 = rng.random_range(r.start..r.end);
				BenchValue::Int(v as i64)
			}
			ValueGenerator::FloatRange(r) => {
				let v = rng.random_range(r.start..r.end);
				BenchValue::Float(v as f64)
			}
			ValueGenerator::DecimalRange(r) => {
				let v = rng.random_range(r.start..r.end);
				let d = Decimal::try_from(v).unwrap_or(Decimal::ZERO);
				BenchValue::Decimal(d)
			}
			ValueGenerator::StringEnum(a) => {
				let i = rng.random_range(0..a.len());
				BenchValue::String(a[i].to_string())
			}
			ValueGenerator::IntegerEnum(a) => {
				let i = rng.random_range(0..a.len());
				let n = &a[i];
				if let Some(i) = n.as_i64() {
					BenchValue::Int(i)
				} else if let Some(u) = n.as_u64() {
					BenchValue::UInt(u)
				} else {
					BenchValue::Float(n.as_f64().unwrap_or(0.0))
				}
			}
			ValueGenerator::FloatEnum(a) => {
				let i = rng.random_range(0..a.len());
				BenchValue::Float(a[i].as_f64().unwrap_or(0.0))
			}
			ValueGenerator::DecimalEnum(a) => {
				let i = rng.random_range(0..a.len());
				BenchValue::Decimal(a[i])
			}
			ValueGenerator::Array(a) => {
				let mut vec = Vec::with_capacity(a.len());
				for v in a {
					vec.push(v.generate(rng, row));
				}
				BenchValue::Array(vec)
			}
			ValueGenerator::Object(o) => {
				let mut vec = Vec::with_capacity(o.len());
				for (k, v) in o {
					vec.push((k.clone(), v.generate(rng, row)));
				}
				BenchValue::Object(vec)
			}
			ValueGenerator::Vector {
				dim,
				lo,
				hi,
			} => {
				let mut buf = Vec::with_capacity(*dim);
				for _ in 0..*dim {
					buf.push(rng.random_range(*lo..*hi));
				}
				BenchValue::FloatVector(buf)
			}
			ValueGenerator::ClusteredVector {
				dim,
				centroids,
				sigma,
			} => {
				let centroid = &centroids[rng.random_range(0..centroids.len())];
				// `sigma / sqrt(dim)` per component makes the noise vector's
				// length `sigma` overall, so the spread means the same thing at
				// any dimension.
				let scale = *sigma / (*dim as f32).sqrt();
				let mut buf: Vec<f32> =
					centroid.iter().map(|c| c + scale * standard_normal(rng)).collect();
				// Real embeddings are commonly unit-normalised, and it keeps
				// cosine and inner-product rankings consistent with each other.
				normalise(&mut buf);
				BenchValue::FloatVector(buf)
			}
			ValueGenerator::Point {
				lon,
				lat,
			} => {
				let x = rng.random_range(lon.clone());
				let y = rng.random_range(lat.clone());
				BenchValue::Point(x, y)
			}
			ValueGenerator::ClusteredPoint {
				centroids,
				sigma,
			} => {
				let (clon, clat) = centroids[rng.random_range(0..centroids.len())];
				let lon = (clon + *sigma * standard_normal(rng) as f64).clamp(-180.0, 180.0);
				let lat = (clat + *sigma * standard_normal(rng) as f64).clamp(-85.0, 85.0);
				BenchValue::Point(lon, lat)
			}
			ValueGenerator::FileVector {
				data,
			} => BenchValue::FloatVector(data.row(row.unwrap_or(0))),
		}
	}
}

#[derive(Clone, Debug)]
enum Length<Idx>
where
	Idx: FromStr,
{
	Range(Range<Idx>),
	Fixed(Idx),
}

impl<Idx> Length<Idx>
where
	Idx: FromStr,
{
	fn new(s: &str) -> Result<Self>
	where
		<Idx as FromStr>::Err: Display,
	{
		// Get the length config setting
		let parts: Vec<&str> = s.split("..").collect();
		// Check the length parameter
		let r = match parts.len() {
			2 => {
				let min = Idx::from_str(parts[0]).map_err(|e| anyhow!("{e}"))?;
				let max = Idx::from_str(parts[1]).map_err(|e| anyhow!("{e}"))?;
				Self::Range(min..max)
			}
			1 => Self::Fixed(Idx::from_str(parts[0]).map_err(|e| anyhow!("{e}"))?),
			v => {
				bail!("Invalid length generation value: {v}");
			}
		};
		Ok(r)
	}
}

/// The significant digits and the scale of a decimal, ignoring trailing zeros
/// after the point: `1.50` is `(2, 1)`, `1200` is `(4, 0)`.
pub(crate) fn decimal_shape(d: &Decimal) -> (u32, u32) {
	let d = d.normalize();
	(d.mantissa().unsigned_abs().to_string().len() as u32, d.scale())
}

/// The schema columns derived from the value template, used to build column
/// definitions (DDL) and to bind parameter values in column-oriented backends.
#[derive(Clone, Debug)]
pub(crate) struct Columns(pub(crate) Vec<(String, ColumnType)>);

impl Columns {
	fn new(value: &ValueGenerator) -> Result<Self> {
		if let ValueGenerator::Object(o) = value {
			let mut columns = Vec::with_capacity(o.len());
			for (f, g) in o {
				columns.push((f.to_string(), ColumnType::new(g)?));
			}
			Ok(Columns(columns))
		} else {
			bail!("An object was expected, but got: {value:?}");
		}
	}
}

/// The set of column types backends can target. Each variant maps directly to
/// at least one [`BenchValue`] variant.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ColumnType {
	/// UTF-8 text column.
	String,
	/// 32-bit / 64-bit signed integer column.
	Integer,
	/// 32-bit floating-point column.
	Float,
	/// Arbitrary-precision decimal column.
	Decimal,
	/// UTC datetime column.
	DateTime,
	/// UUID column.
	Uuid,
	/// JSON object column.
	Object,
	/// JSON array column.
	Array,
	/// Boolean column.
	Bool,
	/// Opaque byte payload column.
	Bytes,
	/// Fixed-dimension f32 vector column for vector-search backends.
	FloatVector(usize),
	/// 2D geographic point column (`geometry<point>` in SurrealDB, GeoJSON Point in JSON/BSON backends).
	Point,
}

impl ColumnType {
	fn new(v: &ValueGenerator) -> Result<Self> {
		let r = match v {
			ValueGenerator::Object(_) => ColumnType::Object,
			ValueGenerator::Array(_) => ColumnType::Array,
			ValueGenerator::StringEnum(_)
			| ValueGenerator::String(_)
			| ValueGenerator::Text(_)
			| ValueGenerator::Words(_, _)
			| ValueGenerator::Corpus(_) => ColumnType::String,
			ValueGenerator::Integer
			| ValueGenerator::IntegerRange(_)
			| ValueGenerator::IntegerEnum(_) => ColumnType::Integer,
			ValueGenerator::Float
			| ValueGenerator::FloatRange(_)
			| ValueGenerator::FloatEnum(_) => ColumnType::Float,
			ValueGenerator::Decimal
			| ValueGenerator::DecimalRange(_)
			| ValueGenerator::DecimalEnum(_) => ColumnType::Decimal,
			ValueGenerator::DateTime => ColumnType::DateTime,
			ValueGenerator::Bool => ColumnType::Bool,
			ValueGenerator::Uuid => ColumnType::Uuid,
			ValueGenerator::Bytes(_) => ColumnType::Bytes,
			ValueGenerator::Vector {
				dim,
				..
			}
			| ValueGenerator::ClusteredVector {
				dim,
				..
			} => ColumnType::FloatVector(*dim),
			ValueGenerator::Point {
				..
			}
			| ValueGenerator::ClusteredPoint {
				..
			} => ColumnType::Point,
			ValueGenerator::FileVector {
				data,
			} => ColumnType::FloatVector(data.dim),
		};
		Ok(r)
	}
}

#[cfg(test)]
pub(crate) mod test {
	use super::*;
	use tokio::task;

	fn vector_of(template: &str, seed: u64, sample: u32) -> Vec<f32> {
		ValueProvider::new(template)
			.unwrap()
			.with_seed(seed)
			.generate_value_for(ValueStream::Create, sample)
			.get_field("v")
			.and_then(|v| v.as_float_vector())
			.unwrap()
			.to_vec()
	}

	/// A `uuid` field must come from the seeded RNG like every other field.
	/// `Uuid::new_v4` draws its own entropy, so a seeded template containing
	/// one produced a different corpus on every run and on every engine, which
	/// is the opposite of what `seed` promises. `config/vector.toml` has such
	/// a field.
	#[test]
	fn seeded_uuids_are_reproducible() {
		let t = r#"{"id":"uuid","n":"int"}"#;
		let mut a = ValueProvider::new(t).unwrap().with_seed(99);
		let mut b = ValueProvider::new(t).unwrap().with_seed(99);
		for n in [0u32, 1, 17, 999] {
			let va = a.generate_value_for(ValueStream::Create, n);
			let vb = b.generate_value_for(ValueStream::Create, n);
			assert_eq!(va, vb, "sample {n} differed between providers");
		}
	}

	/// A different seed must still give a different uuid, or the fix would have
	/// traded entropy for a constant.
	#[test]
	fn seeded_uuids_vary_with_the_seed() {
		let t = r#"{"id":"uuid"}"#;
		let va =
			ValueProvider::new(t).unwrap().with_seed(1).generate_value_for(ValueStream::Create, 0);
		let vb =
			ValueProvider::new(t).unwrap().with_seed(2).generate_value_for(ValueStream::Create, 0);
		assert_ne!(va, vb);
	}

	#[test]
	fn clustered_vectors_are_unit_length() {
		let v = vector_of(r#"{ "v": "vector:32:clustered:8" }"#, 1, 0);
		assert_eq!(v.len(), 32);
		let norm = v.iter().map(|x| x * x).sum::<f32>().sqrt();
		assert!((norm - 1.0).abs() < 1e-4, "norm was {norm}");
	}

	/// The corpus has to be reconstructible for ground truth, which means the
	/// cluster draw must be part of that determinism, not an extra source of
	/// randomness on top of it.
	#[test]
	fn clustered_vectors_are_deterministic() {
		let tmpl = r#"{ "v": "vector:32:clustered:8" }"#;
		assert_eq!(vector_of(tmpl, 1, 7), vector_of(tmpl, 1, 7));
		assert_ne!(vector_of(tmpl, 1, 7), vector_of(tmpl, 1, 8));
	}

	/// Two corpus seeds should give two different datasets, cluster centres
	/// included — otherwise every seed reuses one structure.
	#[test]
	fn cluster_centres_follow_the_corpus_seed() {
		let tmpl = r#"{ "v": "vector:32:clustered:4" }"#;
		assert_ne!(vector_of(tmpl, 1, 0), vector_of(tmpl, 2, 0));
	}

	/// Tighter clusters must actually be tighter, or `sigma` means nothing.
	#[test]
	fn sigma_controls_cluster_spread() {
		fn spread(sigma: &str) -> f32 {
			let tmpl = format!(r#"{{ "v": "vector:64:clustered:4:{sigma}" }}"#);
			let mut vp = ValueProvider::new(&tmpl).unwrap().with_seed(9);
			let vs: Vec<Vec<f32>> = (0..200u32)
				.map(|i| {
					vp.generate_value_for(ValueStream::Create, i)
						.get_field("v")
						.and_then(|v| v.as_float_vector())
						.expect("template declares `v` as a vector column")
						.to_vec()
				})
				.collect();
			// Mean pairwise cosine distance over a fixed sample of pairs.
			let mut total = 0.0;
			let mut n = 0;
			for i in 0..vs.len() {
				for j in (i + 1)..vs.len() {
					total += 1.0 - vs[i].iter().zip(&vs[j]).map(|(a, b)| a * b).sum::<f32>();
					n += 1;
				}
			}
			total / n as f32
		}
		assert!(spread("0.15") < spread("0.80"), "tighter sigma should cluster more closely");
	}

	#[test]
	fn clustered_template_rejects_bad_parameters() {
		for bad in [
			r#"{ "v": "vector:8:clustered:0" }"#,
			r#"{ "v": "vector:8:clustered:4:0" }"#,
			r#"{ "v": "vector:8:clustered:4:-1" }"#,
			r#"{ "v": "vector:8:clustered:x" }"#,
			r#"{ "p": "point:clustered:0" }"#,
			r#"{ "p": "point:clustered:4:0" }"#,
			r#"{ "p": "point:clustered:4:-1" }"#,
			r#"{ "p": "point:10.0..0.0,0.0..10.0" }"#,
			r#"{ "p": "point:-200.0..0.0,0.0..10.0" }"#,
			r#"{ "p": "point:0.0..10.0,-95.0..10.0" }"#,
		] {
			assert!(ValueProvider::new(bad).is_err(), "should have rejected {bad}");
		}
	}

	#[test]
	fn point_generators_produce_valid_reproducible_points() {
		for tmpl in [
			r#"{ "location": "point" }"#,
			r#"{ "location": "point:-10.0..40.0,35.0..60.0" }"#,
			r#"{ "location": "point:clustered:8" }"#,
			r#"{ "location": "point:clustered:8:0.25" }"#,
		] {
			let mut a = ValueProvider::new(tmpl).unwrap().with_seed(42);
			let mut b = ValueProvider::new(tmpl).unwrap().with_seed(42);
			assert_eq!(a.columns().0, vec![("location".to_string(), ColumnType::Point)]);
			for sample in [0u32, 1, 15, 250] {
				let va = a.generate_value_for(ValueStream::Create, sample);
				let vb = b.generate_value_for(ValueStream::Create, sample);
				assert_eq!(va, vb);
				let (lon, lat) = va.get_field("location").unwrap().as_point().unwrap();
				assert!((-180.0..=180.0).contains(&lon), "lon out of range: {lon}");
				assert!((-90.0..=90.0).contains(&lat), "lat out of range: {lat}");
			}
		}
	}

	/// Write `rows` rows of dimension `dim` in the `.fbin` layout, where row `r`
	/// component `c` holds `r * 10 + c`. The name keeps an upper-case letter to
	/// check the path is not lowercased.
	pub(crate) fn write_fbin(tag: &str, rows: u32, dim: u32) -> std::path::PathBuf {
		let path = std::env::temp_dir()
			.join(format!("crud-bench-Vectors-{tag}-{}.fbin", std::process::id()));
		let mut bytes = Vec::new();
		bytes.extend(rows.to_le_bytes());
		bytes.extend(dim.to_le_bytes());
		for r in 0..rows {
			for c in 0..dim {
				bytes.extend(((r * 10 + c) as f32).to_le_bytes());
			}
		}
		std::fs::write(&path, bytes).unwrap();
		path
	}

	#[test]
	fn vector_file_rows_follow_the_sample_index() {
		let path = write_fbin("rows", 5, 3);
		let template = format!(r#"{{ "v": "vector_file:{}" }}"#, path.display());
		let vp = ValueProvider::new(&template).unwrap();
		assert_eq!(vp.vector_file_rows(), Some(5));
		assert_eq!(vp.columns().0[0].1, ColumnType::FloatVector(3));
		// Seeded or not, and in either stream, sample `n` is row `n`.
		assert_eq!(vector_of(&template, 7, 2), vec![20.0, 21.0, 22.0]);
		let mut unseeded = ValueProvider::new(&template).unwrap();
		let row = unseeded.generate_value_for(ValueStream::Update, 4);
		assert_eq!(
			row.get_field("v").and_then(|v| v.as_float_vector()).unwrap(),
			&[40.0, 41.0, 42.0]
		);
		// Queries count back from the last row.
		let queries = vp.generate_vectors("v", 2, 7).unwrap();
		assert_eq!(queries, vec![vec![40.0, 41.0, 42.0], vec![30.0, 31.0, 32.0]]);
		assert!(vp.generate_vectors("v", 6, 7).is_err());
		std::fs::remove_file(path).unwrap();
	}

	#[test]
	fn vector_file_rejects_a_truncated_file() {
		let path = write_fbin("short", 5, 3);
		let bytes = std::fs::read(&path).unwrap();
		std::fs::write(&path, &bytes[..bytes.len() - 4]).unwrap();
		let template = format!(r#"{{ "v": "vector_file:{}" }}"#, path.display());
		assert!(ValueProvider::new(&template).is_err());
		std::fs::remove_file(path).unwrap();
		assert!(ValueProvider::new(&template).is_err(), "a missing file should be rejected");
	}

	#[test]
	fn vector_file_rejects_bad_headers_and_values() {
		// A header whose byte count overflows `u64` must not pass the length check.
		let huge = write_fbin("huge", 1, 1);
		let mut header = 0x8000_0000u32.to_le_bytes().to_vec();
		header.extend(0x8000_0000u32.to_le_bytes());
		std::fs::write(&huge, header).unwrap();
		let template = format!(r#"{{ "v": "vector_file:{}" }}"#, huge.display());
		assert!(ValueProvider::new(&template).is_err());
		std::fs::remove_file(huge).unwrap();
		// A non-finite component is refused, wherever it is.
		let path = write_fbin("nan", 2, 2);
		let clean = std::fs::read(&path).unwrap();
		let template = format!(r#"{{ "v": "vector_file:{}" }}"#, path.display());
		for (bad, at, place) in [
			(f32::NAN, 12, "row 0, component 1"),
			(f32::INFINITY, 16, "row 1, component 0"),
			(f32::NEG_INFINITY, 20, "row 1, component 1"),
		] {
			let mut bytes = clean.clone();
			bytes[at..at + 4].copy_from_slice(&bad.to_le_bytes());
			std::fs::write(&path, bytes).unwrap();
			let err = ValueProvider::new(&template).err().unwrap().to_string();
			assert!(err.contains(place), "{bad}: {err}");
		}
		std::fs::remove_file(path).unwrap();
		// An empty path is refused.
		assert!(ValueProvider::new(r#"{ "v": "vector_file:" }"#).is_err());
	}

	#[test]
	fn vector_file_tag_is_case_insensitive_and_rows_are_per_field() {
		let short = write_fbin("short-field", 4, 2);
		let long = write_fbin("long-field", 9, 2);
		let template = format!(
			r#"{{ "a": "VECTOR_FILE:{}", "b": "vector_file:{}", "c": "vector:2", "d": {{ "e": "vector_file:{}" }} }}"#,
			short.display(),
			long.display(),
			short.display(),
		);
		let vp = ValueProvider::new(&template).unwrap();
		assert_eq!(vp.vector_file_rows(), Some(4));
		assert_eq!(vp.vector_file_rows_for("a").unwrap(), Some(4));
		assert_eq!(vp.vector_file_rows_for("b").unwrap(), Some(9));
		assert_eq!(vp.vector_file_rows_for("c").unwrap(), None);
		// A nested column, or one that is missing, is not a scannable field.
		assert!(vp.vector_file_rows_for("d.e").is_err());
		assert!(vp.vector_file_rows_for("missing").is_err());
		// A nested file still bounds the corpus.
		let nested = format!(r#"{{ "d": {{ "e": "vector_file:{}" }} }}"#, short.display());
		assert_eq!(ValueProvider::new(&nested).unwrap().vector_file_rows(), Some(4));
		// The digest follows the contents, not the path.
		let before = vp.vector_file_digests();
		assert!(before.contains(&short.display().to_string()));
		let mut bytes = std::fs::read(&short).unwrap();
		bytes[8..12].copy_from_slice(&7.5f32.to_le_bytes());
		std::fs::write(&short, bytes).unwrap();
		assert_ne!(ValueProvider::new(&template).unwrap().vector_file_digests(), before);
		assert_eq!(ValueProvider::new(r#"{ "c": "vector:2" }"#).unwrap().vector_file_digests(), "");
		for p in [short, long] {
			std::fs::remove_file(p).unwrap();
		}
	}

	fn corpus_text(template: &str, seed: u64, sample: u32) -> String {
		match ValueProvider::new(template)
			.unwrap()
			.with_seed(seed)
			.generate_value_for(ValueStream::Create, sample)
			.get_field("t")
		{
			Some(BenchValue::String(text)) => text.clone(),
			other => panic!("expected a string, got {other:?}"),
		}
	}

	/// Vocabulary words are distinct, so a rank's frequency is the word's.
	#[test]
	fn corpus_vocabulary_words_are_distinct() {
		let words: Vec<String> = (0..20_000).map(vocabulary_word).collect();
		let distinct: std::collections::HashSet<&String> = words.iter().collect();
		assert_eq!(distinct.len(), words.len());
		assert_eq!(vocabulary_word(0), "baba");
		assert!(words.iter().all(|w| w.len() >= 4));
	}

	/// A planted term is carried by the share of documents its probability
	/// gives, the most common words by many and the rarest by few, and a seeded
	/// corpus is the same text for the same sample.
	#[test]
	fn corpus_plants_terms_at_their_document_frequencies() {
		let template =
			r#"{ "t": "corpus:60;5000;1.0;kolvak@0.9,trimbol@0.5,quorlat@0.05,vexin@0.005" }"#;
		let docs = 20_000u32;
		let mut carrying = [0u32; 4];
		let (mut first, mut last) = (0u32, 0u32);
		for n in 0..docs {
			let text = corpus_text(template, 7, n);
			let words: Vec<&str> = text.split(' ').collect();
			assert!((60..=72).contains(&words.len()), "{}", words.len());
			for (at, term) in ["kolvak", "trimbol", "quorlat", "vexin"].iter().enumerate() {
				if words.contains(term) {
					carrying[at] += 1;
				}
			}
			first += u32::from(words.contains(&"baba"));
			last += u32::from(words.contains(&vocabulary_word(4_999).as_str()));
		}
		for (at, share) in [0.9, 0.5, 0.05, 0.005].iter().enumerate() {
			let found = carrying[at] as f64 / docs as f64;
			assert!((found - share).abs() <= share * 0.1 + 0.002, "term {at}: {found} vs {share}");
		}
		assert!(first > docs * 9 / 10, "the commonest word is in most documents: {first}");
		assert!(last < docs / 50, "the rarest word is in few documents: {last}");
		assert_eq!(corpus_text(template, 7, 11), corpus_text(template, 7, 11));
		assert_ne!(corpus_text(template, 7, 11), corpus_text(template, 8, 11));
	}

	#[test]
	fn corpus_rejects_bad_specs() {
		for template in [
			r#"{ "t": "corpus:60;5000" }"#,
			r#"{ "t": "corpus:60;0;1.0" }"#,
			r#"{ "t": "corpus:60;100;-1" }"#,
			r#"{ "t": "corpus:60;100;1.0;kolvak" }"#,
			r#"{ "t": "corpus:60;100;1.0;kolvak@1.5" }"#,
			r#"{ "t": "corpus:60;100;1.0;baba@0.5" }"#,
		] {
			assert!(ValueProvider::new(template).is_err(), "{template}");
		}
		assert!(ValueProvider::new(r#"{ "t": "corpus:40..60;100;0.8" }"#).is_ok());
	}

	#[tokio::test]
	async fn check_all_values_are_unique() {
		let vp = ValueProvider::new(r#"{ "int": "int", "int_range": "int:1..99"}"#).unwrap();
		let mut v = vp.clone();
		let f1 = task::spawn(async move { (v.generate_value(), v.generate_value()) });
		let mut v = vp.clone();
		let f2 = task::spawn(async move { (v.generate_value(), v.generate_value()) });
		let (v1a, v1b) = f1.await.unwrap();
		let (v2a, v2b) = f2.await.unwrap();
		assert_ne!(v1a, v1b);
		assert_ne!(v2a, v2b);
		assert_ne!(v1a, v2a);
		assert_ne!(v1b, v2b);
	}
}
