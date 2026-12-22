//! `crud-bench` entrypoint: CLI arguments, scan/batch configuration types, and the main `run` loop.
//!
//! Datastore implementations live in sibling modules; workload loading uses [`crate::config`].

use crate::benchmark::Benchmark;
use crate::config::load_bench_toml;
use crate::database::Database;
use crate::keyprovider::KeyProvider;
use crate::reuse::{Manifest, RunMode, Shape};
use crate::terminal::ColorChoice;
use crate::valueprovider::{Columns, ValueProvider};
use crate::vectorfilter::{FilterField, VectorFilter};
use anyhow::{Context, Result, bail};
use clap::{Parser, ValueEnum};
use docker::Container;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::fs::File;
use std::io::{IsTerminal, Write};
use tokio::runtime;

// Benchmark modules
mod allocator;
mod benchmark;
mod chart;
mod config;
mod database;
mod dialect;
mod docker;
mod engine;
mod keyprovider;
mod memory;
mod profiling;
mod resources;
mod result;
mod reuse;
#[cfg(feature = "surrealdb")]
mod storage;
mod system;
mod terminal;
mod util;
mod value;
mod valueprovider;
mod vectorfilter;
mod vectorgt;
mod workloads;

// Datastore adapters
mod adapters;

/// Command-line interface for a single benchmark run.
#[derive(Parser, Debug)]
#[command(term_width = 0)]
pub(crate) struct Args {
	/// An optional name for the test, used as a suffix for the JSON result file name
	#[arg(short, long)]
	pub(crate) name: Option<String>,

	/// The database to benchmark
	#[arg(short, long)]
	pub(crate) database: Database,

	/// Specify a custom Docker image
	#[arg(short, long)]
	pub(crate) image: Option<String>,

	/// Whether to run Docker in privileged mode
	#[arg(short, long)]
	pub(crate) privileged: bool,

	/// Specify a custom endpoint to connect to
	#[arg(short, long)]
	pub(crate) endpoint: Option<String>,

	/// Maximum number of blocking threads (default is the number of CPU cores)
	#[arg(short, long, default_value=num_cpus::get().to_string(), value_parser=clap::value_parser!(u32).range(1..))]
	pub(crate) blocking: u32,

	/// Number of async runtime workers (default is the number of CPU cores)
	#[arg(short, long, default_value=num_cpus::get().to_string(), value_parser=clap::value_parser!(u32).range(1..))]
	pub(crate) workers: u32,

	/// Number of concurrent clients
	#[arg(short, long, default_value = "1", value_parser=clap::value_parser!(u32).range(1..))]
	pub(crate) clients: u32,

	/// Number of concurrent threads per client
	#[arg(short, long, default_value = "1", value_parser=clap::value_parser!(u32).range(1..))]
	pub(crate) threads: u32,

	/// Number of samples to be created, read, updated, and deleted
	#[arg(short, long, value_parser=clap::value_parser!(u32).range(1..))]
	pub(crate) samples: u32,

	/// Generate the keys in a pseudo-randomized order
	#[arg(short, long)]
	pub(crate) random: bool,

	/// Whether to ensure data is synced and durable
	#[arg(long, default_value = "false")]
	pub(crate) sync: bool,

	/// Which phases to run, and whether to keep or reuse the dataset.
	///
	/// `all` loads, queries and deletes in one run. `load` creates and updates
	/// the dataset and keeps it; `query` then runs reads and scans against it
	/// without reloading, as many times as needed. A `query` run refuses a
	/// dataset loaded with different settings. Deletes and batches run only
	/// under `all`.
	#[arg(long, value_enum, default_value_t = RunMode::All)]
	pub(crate) mode: RunMode,

	/// Directory recording what a `load` run left behind, checked by `query` runs
	#[arg(long, env = "CRUD_BENCH_DATA_DIR", default_value = ".crud-bench-data")]
	pub(crate) data_dir: String,

	/// Seconds each timed scan leg runs for, when the scan sets no `iterations`.
	///
	/// A leg is measured over a fixed window rather than a fixed count, so its
	/// run time does not grow with the dataset the way `--samples` full scans do.
	#[arg(long, default_value_t = 30.0, value_parser = parse_seconds)]
	pub(crate) measurement_time: f64,

	/// Seconds of untimed warm-up before each timed scan leg's window (0 disables).
	#[arg(long, default_value_t = 5.0, value_parser = parse_seconds)]
	pub(crate) warmup_time: f64,

	/// Fewest iterations a timed window may record, even if the window elapses first.
	/// Keeps a slow leg (an exact KNN sweep) from reporting a single sample.
	#[arg(long, default_value_t = 10, value_parser=clap::value_parser!(u32).range(1..))]
	pub(crate) min_iterations: u32,

	/// Most iterations a timed window may record, even if the window is still open.
	#[arg(long, default_value_t = 10_000_000, value_parser=clap::value_parser!(u32).range(1..))]
	pub(crate) max_iterations: u32,

	/// Per-operation timeout in seconds
	#[arg(long, env = "CRUD_BENCH_OPERATION_TIMEOUT", default_value = "1800", value_parser=clap::value_parser!(u64).range(1..))]
	pub(crate) operation_timeout: u64,

	/// Whether to enable disk persistence for Redis-family databases
	#[arg(long, default_value = "false")]
	pub(crate) persisted: bool,

	/// Use optimised database configurations instead of defaults
	#[arg(long, default_value = "false")]
	pub(crate) optimised: bool,

	/// When to use colour in terminal output (`NO_COLOR` disables colour for `auto` and `always`).
	#[arg(long, value_enum, default_value_t = ColorChoice::Auto)]
	pub(crate) color: ColorChoice,

	/// The type of the key
	#[arg(short, long, default_value_t = KeyType::Integer, value_enum)]
	pub(crate) key: KeyType,

	/// Print-out an example of a generated value
	#[arg(long)]
	pub(crate) show_sample: bool,

	/// Sample CPU, memory and disk of this process and its children instead of crud-bench itself.
	/// Use it to measure a database server that crud-bench did not start
	#[arg(long, value_parser=clap::value_parser!(u32).range(0..))]
	pub(crate) pid: Option<u32>,

	/// Store benchmark results in SurrealDB
	#[arg(long)]
	pub(crate) store_results: bool,

	/// SurrealDB endpoint for storing results
	#[arg(long, env = "CRUD_BENCH_STORAGE_ENDPOINT", default_value = "ws://localhost:8000")]
	pub(crate) storage_endpoint: String,

	/// Path to the benchmark configuration file
	#[arg(long, env = "CRUD_BENCH_CONFIG", default_value = "config/bench.toml")]
	pub(crate) config: String,

	/// Skip all scan benchmarks
	#[arg(long, default_value = "false")]
	pub(crate) skip_scans: bool,

	/// Skip all batch benchmarks
	#[arg(long, default_value = "false")]
	pub(crate) skip_batches: bool,

	/// Skip index operations, but still table scan queries
	#[arg(long, default_value = "false")]
	pub(crate) skip_indexes: bool,

	/// Emit debug phase markers for log-based tooling
	#[arg(long, default_value_t = false)]
	pub(crate) emit_phase_markers: bool,

	/// Seed for generated row content, overriding `seed` in the benchmark TOML.
	/// With a seed the corpus is a pure function of `(seed, sample)`, which
	/// makes a run reproducible and lets vector-search ground truth reconstruct
	/// the corpus instead of reading it back. Without one, values come from
	/// entropy as before.
	#[arg(long)]
	pub(crate) corpus_seed: Option<u64>,

	/// Seconds a vector index may be warmed before a timed leg, per scan.
	///
	/// Warming stops on its own once latency plateaus; this is only a safety
	/// cap. Raise it for large corpora — a truncated warm-up leaves the index
	/// cold and understates its speed, and the run says so when it happens.
	#[arg(long, default_value_t = 30)]
	pub(crate) vector_warmup_seconds: u64,

	/// Directory holding cached vector-search ground truth. The answer key is a
	/// pure function of the corpus and query seeds, so it is computed once and
	/// reused across engines and runs.
	#[arg(long, env = "CRUD_BENCH_GROUND_TRUTH_CACHE", default_value = ".crud-bench-gt")]
	pub(crate) ground_truth_cache: String,
}

/// Parses a non-negative, finite number of seconds.
fn parse_seconds(raw: &str) -> Result<f64, String> {
	let v: f64 = raw.parse().map_err(|e| format!("{e}"))?;
	if v.is_finite() && v >= 0.0 {
		Ok(v)
	} else {
		Err("must be a non-negative number of seconds".into())
	}
}

/// Primary key shape and size for generated record ids.
#[derive(Debug, ValueEnum, Clone, Copy)]
pub(crate) enum KeyType {
	/// 4 bytes integer
	Integer,
	/// 26 ascii bytes
	String26,
	/// 90 ascii bytes
	String90,
	/// 250 ascii bytes
	String250,
	/// 506 ascii bytes
	String506,
	/// UUID type 7
	Uuid,
}

/// Expanded scan benchmarks ready to execute (one [`Scan`] per row after multi-run expansion).
pub(crate) type Scans = Vec<Scan>;

/// Batch throughput cases from the benchmark TOML.
pub(crate) type Batches = Vec<BatchOperation>;

/// One row inside a multi-run scan entry (`runs` on [`ScanSpec`]).
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ScanRun {
	/// Label for this run in results and CLI output.
	name: String,
	/// Timed iterations for this run, overriding the parent [`ScanSpec`]
	/// `iterations` when set.
	///
	/// One count cannot serve a `runs` array that mixes leg kinds. A bruteforce
	/// KNN leg is a full table scan — seconds per query at 100k rows — while the
	/// graph-index legs beside it answer in under a millisecond; a count that
	/// gives the graph legs a decent sample makes the exact leg take an hour.
	/// Without this the only way out is splitting one scan into two `[[scans]]`
	/// blocks with separate ids, which fragments the results for no real reason.
	iterations: Option<usize>,
	/// Seconds this run is measured for, overriding the parent [`ScanSpec`]
	/// `measurement_time`. Ignored when `iterations` is set.
	#[serde(default)]
	measurement_time: Option<f64>,
	/// `ID`, `FULL`, or `COUNT`; overrides the parent [`ScanSpec`] `projection` when set.
	projection: Option<String>,
	/// Per-run vector-query override (e.g. each algorithm leg with its own strategy).
	#[serde(default)]
	vector_query: Option<VectorQuerySpec>,
}

/// Deserialized scan file entry: either a single [`Scan`] (`name`) or several (`runs`), never both.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ScanSpec {
	/// Stable identifier for grouping, results, and index job names when `with_index` is set.
	id: String,
	/// Concurrent clients for this scan's timed legs, capped at `--clients`.
	/// Defaults to `--clients`.
	///
	/// A query that answers in well under a millisecond spends its time
	/// queueing rather than working at the default concurrency — a KNN scan
	/// measured 0.4ms at one client and ~1500ms at sixty-four, which is the
	/// queue, not the index. Latency for such a scan only means something at a
	/// low setting.
	#[serde(default)]
	pub(crate) clients: Option<u32>,
	/// Threads per client for this scan's timed legs. Defaults to `--threads`.
	/// Must be at least 1: zero spawns no workers, and the phase would still
	/// report a result for iterations that never ran.
	#[serde(default)]
	pub(crate) threads: Option<u32>,

	/// Display name for a single-run scan; omit when using `runs` instead (mutually exclusive).
	name: Option<String>,
	/// Multiple named projections sharing the same parameters; omit when using `name` instead.
	runs: Option<Vec<ScanRun>>,
	/// Fixed number of timed scan iterations. When unset the leg is measured
	/// over a time window instead (`measurement_time`, else `--measurement-time`).
	iterations: Option<usize>,
	/// Seconds the leg is measured for when `iterations` is unset; falls back to
	/// CLI `--measurement-time`.
	#[serde(default)]
	measurement_time: Option<f64>,
	/// Seconds of untimed warm-up before the window; falls back to CLI `--warmup-time`.
	#[serde(default)]
	warmup_time: Option<f64>,
	/// Per-dialect filter fragments (`WHERE`); omit for unrestricted/table scans.
	condition: Option<Condition>,
	/// Per-dialect `ORDER BY` fragments; omit for unordered scans.
	order_by: Option<OrderByClause>,
	/// Per-dialect fields added to an `ID` or `FULL` projection, such as a
	/// score an `order_by` names by its alias; omit for none.
	#[serde(default)]
	extra_fields: Option<ExtraFields>,
	/// Row offset before returning results (`OFFSET` / `SKIP`).
	start: Option<usize>,
	/// Maximum rows to return (`LIMIT`).
	limit: Option<usize>,
	/// Expected row count for validation when set.
	expect: Option<usize>,
	/// `ID`, `FULL`, or `COUNT`; applies to single-run entries or as default for [`ScanRun`] rows.
	projection: Option<String>,
	/// Index definition for indexed-scan legs; omit for heap/table scans only.
	with_index: Option<Index>,
	/// Further named indexes the indexed legs read beside `with_index`.
	#[serde(default)]
	with_indexes: Vec<Index>,
	/// Mixed read/write legs after each scan sample; omitted in config deserializes as empty (read-only).
	#[serde(default)]
	with_writes: Vec<ScanWithWrites>,
	/// Vector-search query spec; presence flips this scan into a KNN run.
	/// May be overridden per-run by `runs[].vector_query`.
	#[serde(default)]
	vector_query: Option<VectorQuerySpec>,
}

impl ScanSpec {
	/// Turns one spec entry into one or more [`Scan`] values, validating `name` vs `runs`.
	fn into_scans(self, spec_group: u32) -> Result<Vec<Scan>> {
		let ScanSpec {
			id,
			clients,
			threads,
			name,
			runs,
			iterations,
			measurement_time,
			warmup_time,
			condition,
			order_by,
			extra_fields,
			start,
			limit,
			expect,
			projection,
			with_index,
			with_indexes,
			with_writes,
			vector_query,
		} = self;

		if id.trim().is_empty() {
			bail!("each scan entry must have a non-empty `id`");
		}
		if !with_indexes.is_empty() && with_index.is_none() {
			bail!("scan `{id}`: `with_indexes` needs a `with_index` beside it");
		}
		if with_indexes.iter().any(|index| index.name.as_deref().is_none_or(str::is_empty)) {
			bail!("scan `{id}`: each `with_indexes` entry needs a `name`");
		}

		match (name, runs) {
			(Some(_), Some(_)) => {
				bail!("scan entry must specify either `name` or `runs`, not both");
			}
			(None, None) => {
				bail!("scan entry must include a non-empty `name` or a non-empty `runs` array");
			}
			(None, Some(r)) if r.is_empty() => {
				bail!("scan entry must include a non-empty `name` or a non-empty `runs` array");
			}
			(Some(n), None) => {
				if n.is_empty() {
					bail!("scan `name` must not be empty");
				}
				Ok(vec![Scan {
					id: id.clone(),
					clients,
					threads,
					spec_group,
					multi_run_spec: false,
					name: n,
					iterations,
					measurement_time,
					warmup_time,
					condition,
					order_by,
					extra_fields,
					start,
					limit,
					expect,
					projection,
					with_index,
					with_indexes,
					with_writes,
					vector_query,
				}])
			}
			(None, Some(runs)) => {
				let multi_run_spec = runs.len() > 1;
				let default_projection = projection.clone();
				let mut out = Vec::with_capacity(runs.len());
				for run in runs {
					if run.name.is_empty() {
						bail!("each entry in `runs` must have a non-empty `name`");
					}
					let run_projection = run.projection.or_else(|| default_projection.clone());
					let run_vq = run.vector_query.or_else(|| vector_query.clone());
					let run_iterations = run.iterations.or(iterations);
					out.push(Scan {
						id: id.clone(),
						clients,
						threads,
						spec_group,
						multi_run_spec,
						name: run.name,
						iterations: run_iterations,
						measurement_time: run.measurement_time.or(measurement_time),
						warmup_time,
						condition: condition.clone(),
						order_by: order_by.clone(),
						extra_fields: extra_fields.clone(),
						start,
						limit,
						expect,
						projection: run_projection,
						with_index: with_index.clone(),
						with_indexes: with_indexes.clone(),
						with_writes: with_writes.clone(),
						vector_query: run_vq,
					});
				}
				Ok(out)
			}
		}
	}
}

/// Expands each [`ScanSpec`] into one or more [`Scan`] rows (multi-run specs produce several rows).
fn expand_scan_specs(specs: Vec<ScanSpec>) -> Result<Scans> {
	let mut scans = Scans::new();
	for (group, spec) in specs.into_iter().enumerate() {
		scans.extend(spec.into_scans(group as u32)?);
	}
	Ok(scans)
}

/// Applies `--skip-indexes` to both explicit indexes and vector scans that build physical indexes.
fn skip_index_operations(scans: &mut Scans, database: Database) {
	scans.retain_mut(|scan| {
		if let Some(index) = scan.with_index.as_mut() {
			index.skip = true;
		}

		// A filter index is a physical index too, whatever the strategy.
		!scan.vector_query.as_ref().is_some_and(|vq| {
			database.vector_scan_builds_index(&vq.index_strategy)
				|| (vq.filter_index && !vq.filters.is_empty())
		})
	});
}

/// Index types whose DDL applies to the whole table and accepts no `FIELDS` clause.
/// Empty `Index.fields` is only valid when `index_type` is one of these.
const FIELDLESS_INDEX_TYPES: &[&str] = &["count"];

fn is_fieldless_index_type(kind: Option<&str>) -> bool {
	matches!(kind, Some(k) if FIELDLESS_INDEX_TYPES.contains(&k))
}

/// Check every `vector_file:` column holds the rows a run takes from it: one
/// per sample, and for a scanned column, its queries after those. Every KNN
/// scan must also name a top-level vector column.
pub(crate) fn validate_vector_files(
	samples: u32,
	scans: &[Scan],
	vp: &ValueProvider,
) -> Result<()> {
	if let Some(rows) = vp.vector_file_rows()
		&& samples as usize > rows
	{
		bail!(
			"{samples} samples were asked for, but a vector file in the template holds {rows} rows"
		);
	}
	for scan in scans {
		let Some(vq) = &scan.vector_query else {
			continue;
		};
		// A KNN scan on anything but a top-level vector column would fail only
		// once the load is done, so it is refused here, file or not.
		if let Some(rows) = vp
			.vector_file_rows_for(&vq.field)
			.with_context(|| format!("scan `{}`: vector_query.field", scan.name))?
		{
			let needed = (samples as usize).saturating_add(vq.holdout.count);
			if needed > rows {
				bail!(
					"scan `{}`: {samples} samples and {} queries need {needed} rows, but the vector file of `{}` holds {rows}",
					scan.name,
					vq.holdout.count,
					vq.field,
				);
			}
		}
	}
	Ok(())
}

/// Every scan with a non-skipped `with_index` must supply a non-empty `id` for datastore index names.
/// Vector-search scans use `vector_query.field` to drive both index creation and the KNN query;
/// `with_index` is reserved for non-vector indexed scans and rejected on vector entries.
/// `with_index.fields` must be non-empty unless `index_type` is one of [`FIELDLESS_INDEX_TYPES`] —
/// otherwise the per-backend DDL builders emit broken `FIELDS ` clauses and fail at runtime.
fn validate_scan_index_ids(scans: &[Scan]) -> Result<()> {
	for scan in scans {
		// Zero workers spawns no tasks, but the phase still builds an
		// `OperationResult` from the requested iteration count — zero latency
		// and unbounded throughput for work that never happened. `clients` is
		// additionally clamped to the pool at run time; neither may be zero.
		if scan.threads == Some(0) {
			bail!("scan `{}`: threads must be >= 1", scan.name);
		}
		if scan.clients == Some(0) {
			bail!("scan `{}`: clients must be >= 1", scan.name);
		}
		if let Some(ref idx) = scan.with_index
			&& !idx.skip
		{
			scan.required_index_id()?;
			let kind = idx.index_type.as_deref();
			if is_fieldless_index_type(kind) {
				if !idx.fields.is_empty() {
					bail!(
						"scan `{}`: with_index.index_type = `{}` takes no `fields` — remove the `fields` entry",
						scan.name,
						kind.unwrap()
					);
				}
			} else if idx.fields.is_empty() {
				bail!(
					"scan `{}`: with_index.fields must be non-empty (only fieldless index types such as `count` may omit fields)",
					scan.name
				);
			}
			if kind == Some("spatial") && idx.unique == Some(true) {
				bail!(
					"scan `{}`: with_index.index_type = `spatial` cannot be combined with `unique = true`",
					scan.name
				);
			}
		}
		if let Some(ref vq) = scan.vector_query {
			if vq.top_k == 0 {
				bail!("scan `{}`: vector_query.top_k must be > 0", scan.name);
			}
			if vq.field.trim().is_empty() {
				bail!("scan `{}`: vector_query.field must be non-empty", scan.name);
			}
			// The answer key stores a fixed depth beyond `top_k`, so a tolerance
			// wider than that depth can admit would score legitimately-returned
			// boundary neighbours as misses.
			if !(0.0..=crate::vectorgt::MAX_TIE_EPSILON).contains(&vq.tie_epsilon) {
				bail!(
					"scan `{}`: vector_query.tie_epsilon must be between 0.0 and {}",
					scan.name,
					crate::vectorgt::MAX_TIE_EPSILON
				);
			}
			// A sweep expands into one timed leg per value, so an empty list
			// would silently produce no legs at all rather than an error.
			let sweep = vq.index_strategy.search_values();
			if !matches!(vq.index_strategy, VectorIndexStrategy::Bruteforce) {
				if sweep.is_empty() {
					bail!("scan `{}`: the search parameter list must not be empty", scan.name);
				}
				if let Some(bad) = sweep.iter().position(|v| *v == 0) {
					bail!(
						"scan `{}`: search parameter values must be > 0 (index {bad} is 0)",
						scan.name
					);
				}
				if sweep.iter().any(|v| (*v as usize) < vq.top_k) {
					bail!(
						"scan `{}`: search parameter values must be >= top_k ({}); a budget \
						 narrower than k cannot return k neighbours",
						scan.name,
						vq.top_k
					);
				}
			}
			if scan.with_index.is_some() {
				bail!(
					"scan `{}`: vector scans must not declare `with_index` — the index (when needed) is derived from `vector_query.field`",
					scan.name
				);
			}
			// Without at least one query vector, `VectorQuerySet::pick` panics
			// on the first scan iteration (sample % 0). Catch the
			// configuration error at parse time.
			let VectorHoldout {
				count,
				..
			} = vq.holdout;
			if count == 0 {
				bail!("scan `{}`: vector_query.holdout.count must be > 0", scan.name);
			}
			// Mixed read/write workloads on a vector index need separate
			// plumbing (the write path would invalidate the index between
			// scan iterations). Reject the combination at parse time so the
			// benchmark doesn't silently drop the write legs and report
			// read-only KNN as if it were a mixed workload.
			if !scan.with_writes.is_empty() {
				bail!(
					"scan `{}`: vector_query with `with_writes` is not supported — mixed read/write workloads on a vector index need separate plumbing",
					scan.name
				);
			}
		}
	}
	Ok(())
}

/// Validate every vector scan's filters against the schema and collect the
/// distinct columns they touch.
///
/// Both halves belong together: deciding whether a predicate is expressible
/// means resolving its column, and the resolved column is exactly what the
/// engines need. Redis in particular has to know the full set *before the first
/// row is written*, because its vector index is built over a `vec:{key}` HASH
/// that the CRUD path dual-writes — a filter column missing from that mirror is
/// not a query error, it is a query that silently matches nothing.
///
/// Running at startup also means a misconfigured predicate stops the run before
/// a container is started, rather than after a ground-truth sweep over a
/// million rows.
fn collect_vector_filter_fields(scans: &[Scan], columns: &Columns) -> Result<Vec<FilterField>> {
	let mut fields: Vec<FilterField> = Vec::new();
	for scan in scans {
		let Some(vq) = scan.vector_query.as_ref() else {
			continue;
		};
		if vq.filter_index && vq.filters.is_empty() {
			bail!(
				"scan `{}`: `filter_index = true` indexes the filter columns, but the scan has \
				 no `filters`",
				scan.name
			);
		}
		if let Some(iterative) = &vq.iterative_scan {
			if !matches!(vq.index_strategy, VectorIndexStrategy::Hnsw { .. }) {
				bail!(
					"scan `{}`: `iterative_scan` is an HNSW search setting, but the scan's \
					 `index_strategy` is not HNSW",
					scan.name
				);
			}
			// pgvector's GUC is a signed 32-bit integer; a value outside it
			// would fail at the first leg rather than here.
			if iterative.max_scan_tuples.is_some_and(|n| n == 0 || n > i32::MAX as u32) {
				bail!(
					"scan `{}`: `iterative_scan.max_scan_tuples` must be between 1 and {}",
					scan.name,
					i32::MAX
				);
			}
			if iterative.scan_mem_multiplier.is_some_and(|m| !(1.0..=1000.0).contains(&m)) {
				bail!(
					"scan `{}`: `iterative_scan.scan_mem_multiplier` must be between 1 and 1000",
					scan.name
				);
			}
		}
		for (i, filter) in vq.filters.iter().enumerate() {
			filter.validate(columns).map_err(|e| anyhow::anyhow!("scan `{}`: {e}", scan.name))?;
			// A duplicate name makes two legs indistinguishable in the results
			// table, which is the one place the difference between them has to
			// be legible.
			if vq.filters[..i].iter().any(|f| f.name == filter.name) {
				bail!(
					"scan `{}`: two vector filters are both named `{}`; names label the legs in \
					 the results, so they have to be distinct",
					scan.name,
					filter.name
				);
			}
			// A full-text match reads the column through a full-text index the scan builds, so
			// the column is not mirrored beside the vector.
			if filter.op == crate::vectorfilter::FilterOp::Matches {
				continue;
			}
			let Some(kind) = filter.field_kind(columns) else {
				// `validate` above accepts only the types `field_kind` maps.
				bail!(
					"scan `{}`: vector filter `{}` has no usable column kind",
					scan.name,
					filter.name
				);
			};
			if !fields.iter().any(|f| f.name == filter.field) {
				fields.push(FilterField {
					name: filter.field.clone(),
					kind,
				});
			}
		}
	}
	Ok(fields)
}

/// Validate `with_index.index_type = "spatial"` declarations against the value
/// template's columns: every field in `with_index.fields` must exist, the
/// trailing field must be a `point` column, and any leading equality-prefix
/// fields must be non-`point` columns.
fn validate_spatial_indexes(scans: &[Scan], columns: &Columns) -> Result<()> {
	use crate::valueprovider::ColumnType;
	for scan in scans {
		let Some(ref idx) = scan.with_index else {
			continue;
		};
		if idx.skip || idx.index_type.as_deref() != Some("spatial") {
			continue;
		}
		let Some((geom_field, prefix_fields)) = idx.fields.split_last() else {
			bail!("scan `{}`: spatial index requires at least one field", scan.name);
		};
		for prefix in prefix_fields {
			let Some((_, ty)) = columns.0.iter().find(|(n, _)| n == prefix) else {
				bail!(
					"scan `{}`: spatial index prefix field `{prefix}` does not exist in [value]",
					scan.name
				);
			};
			if *ty == ColumnType::Point {
				bail!(
					"scan `{}`: spatial index prefix field `{prefix}` cannot be a `point` column (only the trailing field may be `point`)",
					scan.name
				);
			}
		}
		let Some((_, geom_ty)) = columns.0.iter().find(|(n, _)| n == geom_field) else {
			bail!(
				"scan `{}`: spatial index geometry field `{geom_field}` does not exist in [value]",
				scan.name
			);
		};
		if *geom_ty != ColumnType::Point {
			bail!(
				"scan `{}`: spatial index trailing field `{geom_field}` must be a `point` column, found {geom_ty:?}",
				scan.name
			);
		}
	}
	Ok(())
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
/// Physical or logical index attached to a scan (fulltext, field btree, etc.).
pub(crate) struct Index {
	/// When true, skip index create/drop but still run the query leg (table scan).
	#[serde(default)]
	pub(crate) skip: bool,
	/// A name the index is shared under. Consecutive scans naming the same
	/// index with the same definition build it once, before the first of
	/// them, and drop it after the last; the build is reported on the first.
	/// Without a name, each scan builds its own index, named by the scan id.
	#[serde(default)]
	pub(crate) name: Option<String>,
	/// When true, the scan runs only with its index: the legs without it are
	/// reported as not run. A full-text predicate without its index reads and
	/// tokenises every row, which at a large corpus costs more than the rest
	/// of the scan together.
	#[serde(default)]
	pub(crate) indexed_only: bool,
	/// Columns or paths included in the index. Optional for index types that
	/// don't take field arguments (e.g. SurrealDB COUNT indexes apply to the
	/// whole table).
	#[serde(default)]
	pub(crate) fields: Vec<String>,
	/// Whether the index enforces uniqueness when supported by the backend.
	pub(crate) unique: Option<bool>,
	/// Backend-specific hint, e.g. `"fulltext"`.
	pub(crate) index_type: Option<String>,
}

/// Distance metric used by vector indexes and KNN scans. Each engine maps these
/// to its native operator / function set.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub(crate) enum VectorDistance {
	Cosine,
	Euclidean,
	#[serde(alias = "inner_product", alias = "dot")]
	InnerProduct,
	Manhattan,
}

/// A search-time knob, given either as one value or as a list to sweep.
///
/// A single `ef_search` is one arbitrary point on a curve; the comparison worth
/// making is the curve itself — what recall an index reaches at a given latency.
/// A list is expanded into one timed leg per value over a **single** index
/// build, so tracing the frontier costs one build rather than one per point.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(untagged)]
pub(crate) enum SearchParam {
	/// One value: a single timed leg, as before.
	One(u32),
	/// Several values: one timed leg each, sharing one index build.
	Sweep(Vec<u32>),
}

impl SearchParam {
	/// The values to sweep, in config order.
	pub(crate) fn values(&self) -> Vec<u32> {
		match self {
			SearchParam::One(v) => vec![*v],
			SearchParam::Sweep(v) => v.clone(),
		}
	}
}

/// Algorithm choice for a vector-search scan. Carries the algorithm-specific
/// build/search knobs inline so the config has one place to look for tuning.
/// All knobs are required — benchmark results without explicit parameters
/// are unreproducible and impossible to interpret.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "lowercase", deny_unknown_fields)]
pub(crate) enum VectorIndexStrategy {
	/// Exact KNN by sequential scan — no auxiliary index.
	Bruteforce,
	/// Hierarchical Navigable Small World graph.
	Hnsw {
		m: u32,
		ef_construction: u32,
		ef_search: SearchParam,
	},
	/// DiskANN (Vamana) graph; engines that have not yet wired it return NotSupported.
	#[serde(rename = "diskann")]
	DiskAnn {
		degree: u32,
		l_build: u32,
		alpha: f32,
		l_search: SearchParam,
	},
}

impl VectorIndexStrategy {
	pub(crate) fn requires_index(&self) -> bool {
		matches!(self, Self::Hnsw { .. } | Self::DiskAnn { .. })
	}

	/// Search-time values this strategy sweeps. Empty for bruteforce, which has
	/// no search knob to vary.
	pub(crate) fn search_values(&self) -> Vec<u32> {
		match self {
			VectorIndexStrategy::Bruteforce => Vec::new(),
			VectorIndexStrategy::Hnsw {
				ef_search,
				..
			} => ef_search.values(),
			VectorIndexStrategy::DiskAnn {
				l_search,
				..
			} => l_search.values(),
		}
	}

	/// This strategy pinned to one search value, which is the form an adapter
	/// sees: sweeps are resolved before the spec reaches an engine.
	pub(crate) fn with_search_value(&self, value: u32) -> Self {
		match self {
			VectorIndexStrategy::Bruteforce => VectorIndexStrategy::Bruteforce,
			VectorIndexStrategy::Hnsw {
				m,
				ef_construction,
				..
			} => VectorIndexStrategy::Hnsw {
				m: *m,
				ef_construction: *ef_construction,
				ef_search: SearchParam::One(value),
			},
			VectorIndexStrategy::DiskAnn {
				degree,
				l_build,
				alpha,
				..
			} => VectorIndexStrategy::DiskAnn {
				degree: *degree,
				l_build: *l_build,
				alpha: *alpha,
				l_search: SearchParam::One(value),
			},
		}
	}

	/// The single search value for a resolved leg.
	///
	/// Adapters only ever see a resolved strategy, so a sweep reaching here is a
	/// bug in the expansion rather than a config error; fall back to the first
	/// value rather than panicking mid-benchmark.
	pub(crate) fn search_value(&self) -> u32 {
		self.search_values().first().copied().unwrap_or(0)
	}
}

/// pgvector's iterative index scan (`hnsw.iterative_scan`, pgvector 0.8 and
/// later), for a vector scan's `iterative_scan`.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct IterativeScan {
	/// Whether results may come back slightly out of distance order.
	pub(crate) mode: IterativeScanMode,
	/// Upper bound on the index tuples one query visits
	/// (`hnsw.max_scan_tuples`). Unset keeps pgvector's default of 20000.
	///
	/// Not the only bound: pgvector also ends the scan once its memory passes
	/// `work_mem` × `scan_mem_multiplier`, at roughly 200 to 250 bytes a
	/// visited tuple, so at the default 4 MB `work_mem` a bound much above
	/// 20000 is never reached unless `scan_mem_multiplier` is raised with it.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub(crate) max_scan_tuples: Option<u32>,
	/// The scan's memory budget as a multiple of `work_mem`
	/// (`hnsw.scan_mem_multiplier`, 1 to 1000). Unset keeps pgvector's
	/// default of 1.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub(crate) scan_mem_multiplier: Option<f64>,
}

impl IterativeScan {
	/// How a leg run with this setting is labelled: the mode, and each bound
	/// the config set, so a tuned bound is never read as pgvector's default.
	pub(crate) fn label(&self) -> String {
		let mut parts = vec![format!("iterative_scan = {}", self.mode.as_str())];
		if let Some(n) = self.max_scan_tuples {
			parts.push(format!("max_scan_tuples = {n}"));
		}
		if let Some(m) = self.scan_mem_multiplier {
			parts.push(format!("scan_mem_multiplier = {m}"));
		}
		parts.join(", ")
	}
}

/// The `hnsw.iterative_scan` values that turn iterative scans on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum IterativeScanMode {
	/// Results may be slightly out of order; the cheaper of the two.
	RelaxedOrder,
	/// Results are returned in exact distance order.
	StrictOrder,
}

impl IterativeScanMode {
	/// The value as pgvector and the config spell it.
	pub(crate) fn as_str(self) -> &'static str {
		match self {
			IterativeScanMode::RelaxedOrder => "relaxed_order",
			IterativeScanMode::StrictOrder => "strict_order",
		}
	}
}

/// Query-vector source: vectors generated from `seed` using the schema's own
/// vector generator, so they follow the corpus distribution but are never
/// inserted. Keeping them out of the corpus means no query is its own nearest
/// neighbour. The count and seed make the same query set reproducible
/// across runs and engines.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct VectorHoldout {
	#[serde(default = "default_holdout_count")]
	pub(crate) count: usize,
	#[serde(default = "default_holdout_seed")]
	pub(crate) seed: u64,
}

fn default_holdout_count() -> usize {
	1000
}
fn default_holdout_seed() -> u64 {
	0xC0FFEE_u64
}

impl Default for VectorHoldout {
	fn default() -> Self {
		Self {
			count: default_holdout_count(),
			seed: default_holdout_seed(),
		}
	}
}

/// One vector-search scan configuration attached to a [`Scan`]. The presence of
/// this struct on a scan row is what makes the run a vector benchmark.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct VectorQuerySpec {
	/// Column to compare against (must be a `vector:<dim>` field in the schema).
	pub(crate) field: String,
	/// Number of nearest neighbours to return.
	pub(crate) top_k: usize,
	/// Distance metric — inherited by the index and the query.
	pub(crate) distance: VectorDistance,
	/// Algorithm + params for this scan row.
	pub(crate) index_strategy: VectorIndexStrategy,
	/// Holdout sampling for the query set. Defaults to a 1000-id deterministic holdout.
	#[serde(default)]
	pub(crate) holdout: VectorHoldout,
	/// Predicates the KNN result set is restricted to, one timed leg each over
	/// a **single** index build — the same economy the search-parameter sweep
	/// buys, and for the same reason: an index does not depend on the filter,
	/// so tracing several selectivities should not cost a rebuild apiece.
	///
	/// An unfiltered leg is always run alongside them, first and under the same
	/// build, because the question a filtered benchmark is asked is "what does
	/// filtering cost?" and that is unanswerable without the baseline measured
	/// on the same warm index.
	///
	/// Empty (the default) means one unfiltered leg, exactly as before.
	///
	/// Adapters never see this list: a leg is pinned to its own predicate
	/// before the spec reaches an engine, and read back through
	/// [`Self::filter`] — the same resolution the search sweep goes through.
	#[serde(default)]
	pub(crate) filters: Vec<VectorFilter>,
	/// Also index each filter column before the legs run, and drop it after.
	///
	/// A KNN query restricted by a predicate is answered very differently
	/// depending on whether the predicate's column is indexed: without one an
	/// engine has to test the predicate candidate by candidate, with one it can
	/// turn the predicate into the set of matching rows first. Which of the two
	/// a benchmark measures is a property of the schema rather than the engine,
	/// so it is a switch here, meant to be run as a second scan beside the
	/// default one so both appear in the results.
	///
	/// Each engine indexes the column the way its planner needs to use it —
	/// SurrealDB also declares the column's type, since its pre-filter only
	/// trusts an index on a column that cannot hold arrays; Redis already
	/// indexes filter columns as part of the vector index. The build is not
	/// timed: it is schema setup, not the index under test.
	///
	/// Requires at least one filter.
	#[serde(default)]
	pub(crate) filter_index: bool,
	/// Run pgvector's HNSW scan iteratively: keep reading the index until
	/// enough rows pass the filter, instead of filtering the first `ef_search`
	/// candidates and returning whatever survives.
	///
	/// A tuned configuration rather than pgvector's default, so it is meant to
	/// run as a second scan beside the default one, and it is named in every
	/// leg label and in the result's `vector_query` so the two are never read
	/// as the same thing. Engines with no such setting skip the scan rather
	/// than run their default under its label.
	///
	/// Requires an HNSW strategy.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub(crate) iterative_scan: Option<IterativeScan>,
	/// Relative tolerance when deciding whether a returned neighbour counts as
	/// correct: a hit is accepted when its true distance is within this
	/// fraction of the k-th true distance.
	///
	/// Engines compute distances at different precisions, so rows straddling
	/// the k-th boundary can swap without any real quality difference. The
	/// default of 0.0 is strict recall@k; raise it to stop that showing up as
	/// a recall gap that is not really there. Scoring-time only — changing it
	/// never invalidates a cached answer key.
	#[serde(default)]
	pub(crate) tie_epsilon: f64,
}

impl VectorQuerySpec {
	/// The predicate for a resolved leg, or `None` for the unfiltered one.
	///
	/// Adapters only ever see a resolved spec, so a list reaching here would be
	/// a bug in the leg expansion rather than a config error. Taking the first
	/// entry keeps such a bug a wrong-but-coherent measurement instead of a
	/// panic in the middle of a benchmark.
	pub(crate) fn filter(&self) -> Option<&VectorFilter> {
		self.filters.first()
	}

	/// This spec pinned to one predicate, which is the form an adapter sees.
	pub(crate) fn with_filter(&self, filter: Option<&VectorFilter>) -> Self {
		Self {
			filters: filter.cloned().into_iter().collect(),
			..self.clone()
		}
	}
}

#[derive(Debug, Clone, Deserialize, Serialize)]
/// One executable scan benchmark row after expanding [`ScanSpec`] (includes multi-run variants).
pub(crate) struct Scan {
	/// Stable id from the scan spec (grouping, results, index names when indexed).
	pub(crate) id: String,
	/// Concurrent clients for this scan's timed legs, capped at `--clients`.
	/// Defaults to `--clients`.
	///
	/// A query that answers in well under a millisecond spends its time
	/// queueing rather than working at the default concurrency — a KNN scan
	/// measured 0.4ms at one client and ~1500ms at sixty-four, which is the
	/// queue, not the index. Latency for such a scan only means something at a
	/// low setting.
	#[serde(default)]
	pub(crate) clients: Option<u32>,
	/// Threads per client for this scan's timed legs. Defaults to `--threads`.
	/// Must be at least 1: zero spawns no workers, and the phase would still
	/// report a result for iterations that never ran.
	#[serde(default)]
	pub(crate) threads: Option<u32>,

	/// Which top-level scan JSON object this row came from (CLI grouping only).
	#[serde(skip)]
	pub(crate) spec_group: u32,
	/// True when this row came from a `runs` array with more than one entry (CLI run subheaders).
	#[serde(skip, default)]
	pub(crate) multi_run_spec: bool,
	/// Human-readable title for this scan row (from `name` or a `runs[]` entry).
	name: String,
	/// Fixed number of timed scan iterations. When unset the leg is measured
	/// over a time window instead (`measurement_time`, else `--measurement-time`).
	iterations: Option<usize>,
	/// Seconds the leg is measured for when `iterations` is unset; falls back to
	/// CLI `--measurement-time`.
	#[serde(default)]
	measurement_time: Option<f64>,
	/// Seconds of untimed warm-up before the window; falls back to CLI `--warmup-time`.
	#[serde(default)]
	warmup_time: Option<f64>,
	/// Filter predicates per dialect; omit for full scans.
	condition: Option<Condition>,
	/// Optional `ORDER BY` per datastore (omit for unordered scans).
	#[serde(default)]
	order_by: Option<OrderByClause>,
	/// Optional fields per datastore added to an `ID` or `FULL` projection.
	#[serde(default)]
	pub(crate) extra_fields: Option<ExtraFields>,
	/// Row offset (`OFFSET` / `SKIP`) before returning rows.
	start: Option<usize>,
	/// Maximum rows to return (`LIMIT`).
	limit: Option<usize>,
	/// Asserted cardinality when set.
	expect: Option<usize>,
	/// Result shape: `ID`, `FULL`, or `COUNT`.
	projection: Option<String>,
	/// Optional index specification for indexed scan legs (`skip`, `fields`, etc.).
	pub(crate) with_index: Option<Index>,
	/// Further named indexes the indexed legs read beside `with_index`, built
	/// after it and dropped with it: a query over two fields each holding
	/// their own full-text index. A skipped entry is not built.
	#[serde(default)]
	pub(crate) with_indexes: Vec<Index>,
	/// Read+write workloads (ratio / mode / operation); omit or use `[]` for read-only scans.
	#[serde(default)]
	pub(crate) with_writes: Vec<ScanWithWrites>,
	/// Vector-search query spec for KNN scans. None for non-vector benchmarks.
	#[serde(default)]
	pub(crate) vector_query: Option<VectorQuerySpec>,
}

/// Mixed read/write scan leg: scan iterations plus paired updates that touch indexed columns while
/// keeping approximate match cardinality stable (see `workloads` module).
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ScanWithWrites {
	/// Fraction of iterations that include compensating writes after the scan (0.0–1.0).
	#[serde(default = "default_writes_ratio")]
	pub(crate) ratio: f64,
	/// How writes are interleaved with scan iterations for this leg.
	#[serde(default)]
	pub(crate) mode: ScanWritesMode,
	/// Which datastore operation the write leg performs (currently update-only).
	#[serde(default)]
	pub(crate) operation: ScanWritesOperation,
}

/// Default write ratio when `ratio` is omitted in config (`0.1`).
fn default_writes_ratio() -> f64 {
	0.1
}

#[derive(Debug, Clone, Deserialize, Serialize, Default, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
/// Scheduling of writes relative to scan iterations for mixed workloads.
pub(crate) enum ScanWritesMode {
	/// Perform compensating writes interleaved with scan iterations.
	#[default]
	Interleaved,
}

#[derive(Debug, Clone, Deserialize, Serialize, Default, PartialEq, Eq)]
#[serde(rename_all = "UPPERCASE")]
/// Write operation mixed into an indexed scan workload.
pub(crate) enum ScanWritesOperation {
	/// In-place record updates (same keys as read path).
	#[default]
	Update,
}

impl Scan {
	/// Index / analyzer name for backends that create a physical index (`with_index` without `skip`).
	pub(crate) fn required_index_id(&self) -> Result<&str> {
		let id = self.id.trim();
		if id.is_empty() {
			bail!(
				"scan `{}` has a non-skipped `with_index` but needs a non-empty `id` for the index name",
				self.name
			);
		}
		Ok(id)
	}

	/// The name of the index the scan's indexed legs read: the shared name of
	/// its `with_index`, or else the scan id.
	pub(crate) fn index_name(&self) -> &str {
		self.with_index.as_ref().and_then(|index| index.name.as_deref()).unwrap_or(&self.id)
	}

	/// Returns the scan projection type for adapter code.
	fn projection(&self) -> Result<Projection> {
		match self.projection.as_deref() {
			Some("ID") => Ok(Projection::Id),
			Some("FULL") => Ok(Projection::Full),
			Some("COUNT") => Ok(Projection::Count),
			Some(o) => bail!(format!("Unsupported projection: {}", o)),
			_ => Ok(Projection::Full),
		}
	}
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "UPPERCASE")]
/// What columns or aggregates the scan returns.
pub(crate) enum Projection {
	/// Primary key / id only.
	Id,
	/// Full records.
	Full,
	/// `COUNT` aggregate only.
	Count,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
/// Per-dialect `WHERE` fragments for a filtered scan.
pub(crate) struct Condition {
	/// Generic SQL predicate text (ANSI-ish; used where no dialect override exists).
	sql: Option<String>,
	/// PostgreSQL predicate (`WHERE` fragment only).
	postgres: Option<String>,
	/// SQLite dialect predicate.
	sqlite: Option<String>,
	/// MySQL dialect predicate.
	mysql: Option<String>,
	/// Cypher predicate fragment for Neo4j.
	neo4j: Option<String>,
	/// MongoDB filter document (`serde_json::Value`).
	mongodb: Option<Value>,
	/// ArangoDB AQL predicate fragment.
	arangodb: Option<String>,
	/// SurrealQL predicate fragment.
	surrealdb: Option<String>,
}

/// Per-dialect fields a scan adds to its `ID` or `FULL` projection, after the
/// id or the whole record, for an `order_by` to name by alias or a result to
/// carry: a SurrealQL `ORDER BY` takes a field or a function call, not an
/// expression such as a sum of scores. A datastore whose dialect has no entry
/// runs the scan without them; a `COUNT` projection ignores them.
#[derive(Debug, Clone, Deserialize, Serialize, Default)]
#[serde(deny_unknown_fields)]
pub(crate) struct ExtraFields {
	/// SurrealQL fields, e.g. `search::score(1) + search::score(2) AS score`.
	pub(crate) surrealdb: Option<String>,
}

/// Per-dialect `ORDER BY` fragments for scans (same shape as [`Condition`]).
#[derive(Debug, Clone, Deserialize, Serialize, Default)]
#[serde(deny_unknown_fields)]
pub(crate) struct OrderByClause {
	/// Generic SQL `ORDER BY` expression (minus the keyword).
	pub(crate) sql: Option<String>,
	/// MySQL ordering clause.
	pub(crate) mysql: Option<String>,
	/// Neo4j `ORDER BY` fragment.
	pub(crate) neo4j: Option<String>,
	/// MongoDB sort document.
	pub(crate) mongodb: Option<Value>,
	/// ArangoDB sort expression.
	pub(crate) arangodb: Option<String>,
	/// SurrealQL ordering clause.
	pub(crate) surrealdb: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
/// One batch throughput case (create/read/update/delete many rows per iteration).
pub(crate) struct BatchOperation {
	/// Display name in results.
	pub(crate) name: String,
	/// Which CRUD operation to batch.
	pub(crate) operation: BatchOperationType,
	/// Records per batch transaction or pipeline.
	pub(crate) batch_size: usize,
	/// Number of timed batch iterations; falls back to CLI `--samples` when unset.
	pub(crate) iterations: Option<usize>,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "UPPERCASE")]
/// Batch workload operation kind.
pub(crate) enum BatchOperationType {
	/// Insert many.
	Create,
	/// Read many by key.
	Read,
	/// Update many.
	Update,
	/// Delete many.
	Delete,
}

/// CLI entry: init logging, parse [`Args`], dispatch to [`run`].
fn main() -> Result<()> {
	// Initialise the logger
	env_logger::init();
	// Parse the command line arguments
	let args = Args::parse();
	// Run the benchmark
	run(args)
}

/// Runs the full benchmark lifecycle: Docker (if needed), runtime setup, workload load, datastore run, artifacts.
fn run(args: Args) -> Result<()> {
	// Check if we should profile
	if std::env::var("PROFILE").is_ok() {
		profiling::initialise();
	}
	// Prepare the benchmark
	let mut benchmark = Benchmark::new(&args);
	// Setup the asynchronous runtime
	let runtime = runtime::Builder::new_multi_thread()
		.thread_stack_size(2 * 1024 * 1024) // Set stack size to 5MiB
		.max_blocking_threads(args.blocking as usize) // Set the number of blocking threads
		.worker_threads(args.workers as usize) // Set the number of worker threads
		.thread_name("crud-bench-runtime") // Set the name of the runtime threads
		.enable_all() // Enables all runtime features, including I/O and time
		.build()
		.expect("Failed to create a runtime");
	// Setup the blocking thread pool
	let _ = affinitypool::Builder::new()
		.thread_stack_size(5 * 1024 * 1024) // Set stack size to 5MiB
		.worker_threads(args.blocking as usize) // Set the number of worker threads
		.thread_name("crud-bench-threadpool") // Set the name of the threadpool threads
		.thread_per_core(true) // Try to set a thread per core
		.build()
		.build_global();
	// Display formatting
	if std::io::stdout().is_terminal() {
		println!("--------------------------------------------------");
	}
	// Collect system information
	let system = system::collect();
	// Create benchmark metadata
	let metadata = result::BenchmarkMetadata {
		samples: args.samples,
		clients: args.clients,
		threads: args.threads,
		key_type: format!("{:?}", args.key),
		random: args.random,
		sync: args.sync,
		persisted: args.persisted,
		optimised: args.optimised,
		// Both filled in below, once the benchmark TOML has been read: the
		// seed may come from the config as well as the CLI, and the template
		// comes from the config alone.
		corpus_seed: None,
		template_digest: None,
		// Recorded so a result file says which definition its build rows use;
		// see `BenchmarkMetadata::index_build_timing`.
		index_build_timing: result::INDEX_BUILD_TIMING,
		// Filled in once any container has started, since its process is the
		// one to sample.
		resources: None,
	};
	let mut metadata = metadata;
	// Get database display name
	let name = args.database.name().to_string();
	// Build the key provider
	let kp = KeyProvider::new(args.key, args.random);
	let bench_toml = load_bench_toml(&args.config)?;
	let value_json = serde_json::to_string(&bench_toml.value)?;
	// A CLI seed overrides the config's, so a sweep can vary the corpus without
	// editing the workload file.
	let corpus_seed = args.corpus_seed.or(bench_toml.seed);
	metadata.corpus_seed = corpus_seed;
	let vp = match corpus_seed {
		Some(seed) => ValueProvider::new(&value_json)?.with_seed(seed),
		None => ValueProvider::new(&value_json)?,
	};
	// A `vector_file:` column names its file only by path, so the contents
	// join the template wherever it stands for the corpus.
	let corpus = format!("{value_json}{}", vp.vector_file_digests());
	metadata.template_digest =
		Some(format!("{:016x}", twox_hash::XxHash64::oneshot(0, corpus.as_bytes())));
	benchmark.set_value_template(corpus);
	let mut batches = bench_toml.batches;
	if args.skip_batches {
		batches.clear();
	}
	let mut scans: Scans = expand_scan_specs(bench_toml.scans)?;
	if args.skip_scans {
		scans.clear();
	} else {
		if args.skip_indexes {
			skip_index_operations(&mut scans, args.database);
		}
		validate_scan_index_ids(&scans)?;
		validate_spatial_indexes(&scans, &vp.columns())?;
		// Engines that mirror filter columns into a separate vector-index
		// payload need the whole set before any row is written, which is before
		// a scan is ever looked at.
		benchmark.set_vector_filter_fields(collect_vector_filter_fields(&scans, &vp.columns())?);
	}
	// A vector file too short for the run would otherwise fail after the load,
	// or never, on a load-only run, so it is checked before anything starts.
	validate_vector_files(args.samples, &scans, &vp)?;
	// A split run is only sound against the dataset it was configured for, so
	// this is settled before anything is started: a refused query run must not
	// leave a container behind.
	let database_key = args
		.database
		.to_possible_value()
		.map(|v| v.get_name().to_string())
		.unwrap_or_else(|| name.clone());
	let data_dir = reuse::data_dir(&args.data_dir, &database_key, args.name.as_deref());
	let manifest = Manifest::new(&Shape {
		database: &database_key,
		endpoint: args.endpoint.as_deref(),
		samples: args.samples,
		key_type: format!("{:?}", args.key),
		random: args.random,
		corpus_seed,
		template_digest: metadata.template_digest.as_deref().unwrap_or_default(),
		persisted: args.persisted,
		optimised: args.optimised,
		sync: args.sync,
		vector_filter_fields: &benchmark.vector_filter_fields,
	});
	if args.mode != RunMode::All {
		args.database.supports_reuse(&benchmark)?;
	}
	match args.mode {
		RunMode::Query => reuse::verify(&data_dir, &manifest)?,
		// A load that fails part-way must not leave a dataset a query run accepts.
		RunMode::Load => reuse::clear_manifest(&data_dir)?,
		RunMode::All => {}
	}
	// Check if we should spawn a Docker container
	let container = if args.database.wants_docker(&args.endpoint) {
		// Start the Docker container
		args.database.start_docker(&benchmark)
	} else {
		// No Docker container needed
		None
	};
	// Choose the process the resource columns sample
	let resources = resources::resolve(args.pid, container.as_ref(), args.endpoint.as_deref())?;
	println!("Measuring resources of {resources}");
	benchmark.pid = Some(resources.pid);
	metadata.resources = Some(resources.clone());
	// Run the benchmark
	let res = runtime.block_on(async {
		args.database
			.run(
				&mut benchmark,
				args.key,
				kp,
				vp,
				scans,
				batches,
				Some(name.clone()),
				Some(system),
				Some(metadata),
			)
			.await
	});
	// Check if we should profile
	if std::env::var("PROFILE").is_ok() {
		profiling::process();
	}
	// Output the results
	match res {
		// Output the results
		Ok(res) => {
			if args.mode == RunMode::Load {
				reuse::write_manifest(&data_dir, &manifest)?;
				println!("Dataset loaded; run again with `--mode query` to measure it");
			}
			println!("--------------------------------------------------");
			match container.as_ref().map(Container::image) {
				Some(v) => {
					print!("Benchmark result for {:?} on docker {v}", args.database)
				}
				None => match args.endpoint {
					Some(endpoint) => {
						print!("Benchmark result for {:?}; endpoint => {endpoint}", args.database)
					}
					None => print!("Benchmark result for {:?}", args.database),
				},
			}
			println!("{}", args.name.as_ref().map(|s| format!(" - {s}")).unwrap_or_default());
			println!(
				"CPUs: {} - Blocking threads: {} - Workers: {} - Clients: {} - Threads: {} - Samples: {} - Key: {:?} - Random: {}",
				num_cpus::get(),
				args.blocking,
				args.workers,
				args.clients,
				args.threads,
				args.samples,
				args.key,
				args.random,
			);
			println!("Resources: {resources}");
			println!("--------------------------------------------------");
			println!("{res}");
			println!("--------------------------------------------------");
			if args.show_sample {
				println!("Value sample: {:#}", res.sample.to_json());
				println!("--------------------------------------------------");
			}

			// Serialize the struct to a JSON string
			let json_string = serde_json::to_string_pretty(&res)?;

			// Write the JSON string to a file
			let result_name = args
				.name
				.as_ref()
				.map(|s| format!("result-{s}.json"))
				.unwrap_or_else(|| "result.json".to_string());
			let mut file = File::create(result_name)?;
			file.write_all(json_string.as_bytes())?;

			// Write the CSV file
			let result_csv_name = args
				.name
				.as_ref()
				.map(|s| format!("result-{s}.csv"))
				.unwrap_or_else(|| "result.csv".to_string());
			res.to_csv(&result_csv_name)?;

			// Write the HTML chart file
			let result_html_name = args
				.name
				.as_ref()
				.map(|s| format!("result-{s}.html"))
				.unwrap_or_else(|| "result.html".to_string());
			res.to_html_charts(&result_html_name, &name)?;
			println!("📊 Interactive charts saved to: {}", result_html_name);

			// Store results in SurrealDB if requested
			#[cfg(feature = "surrealdb")]
			if args.store_results {
				match runtime.block_on(async {
					let client = storage::StorageClient::connect(&args.storage_endpoint).await?;
					client.store_result(&res).await
				}) {
					Ok(_) => {
						println!("💾 Results stored in SurrealDB at: {}", args.storage_endpoint)
					}
					Err(e) => {
						eprintln!("⚠️  Failed to store results in SurrealDB: {e}");
					}
				}
			}
			#[cfg(not(feature = "surrealdb"))]
			if args.store_results {
				eprintln!(
					"⚠️  --store-results requires compiling with the 'surrealdb' feature enabled"
				);
			}
			Ok(())
		}
		// Output the errors
		Err(e) => {
			// Print the error output of the benchmark.
			// `{e:#}` renders the full anyhow chain (joined with ": "), so the
			// `query: <sql>` context attached by backend code (see
			// `log_sql_err` in `surrealdb.rs`) appears alongside the underlying
			// driver / KV-store error text.
			eprintln!("--------------------------------------------------");
			eprintln!("Failure: {e:#}");
			eprintln!("--------------------------------------------------");
			// Print the error output of the container
			if container.is_some() {
				match Container::logs() {
					Ok(stdout) => eprintln!("{stdout}"),
					Err(stderr) => eprintln!("{stderr}"),
				}
			}
			Err(e)
		}
	}
}

#[cfg(test)]
/// Unit and integration-style tests for scan expansion and CLI wiring.
mod test {
	use crate::reuse::RunMode;
	use crate::terminal::ColorChoice;
	use crate::valueprovider::ValueProvider;
	use crate::vectorfilter::FilterFieldKind;
	use crate::{
		Args, Database, KeyType, Scans, VectorIndexStrategy, collect_vector_filter_fields,
		expand_scan_specs, run, validate_scan_index_ids,
	};
	use anyhow::Result;
	use serial_test::serial;

	fn vector_scan_spec(strategy: &str) -> Result<Scans> {
		let json = format!(
			r#"[{{ "id": "v", "name": "v", "iterations": 1,
			   "vector_query": {{ "field": "e", "top_k": 10, "distance": "cosine",
			   "index_strategy": {strategy} }} }}]"#
		);
		// Mirror `run`: expansion and validation are separate steps, and the
		// vector checks live in the second.
		let scans = expand_scan_specs(serde_json::from_str(&json)?)?;
		validate_scan_index_ids(&scans)?;
		Ok(scans)
	}

	/// A schema with the column shapes a filter can target.
	const FILTER_TEMPLATE: &str = r#"{
		"tier": "int_enum:0,1,2,3",
		"number": "int:1..5000",
		"status": "string_enum:draft,published,archived",
		"active": "bool",
		"created_at": "datetime",
		"e": "vector:8"
	}"#;

	/// Run a filtered vector scan through the same two steps `run` does, and
	/// return the filter columns the engines would be told to prepare.
	fn filtered_scan(filters: &str) -> Result<Vec<crate::vectorfilter::FilterField>> {
		let json = format!(
			r#"[{{ "id": "v", "name": "v", "iterations": 1,
			   "vector_query": {{ "field": "e", "top_k": 10, "distance": "cosine",
			   "index_strategy": {{ "kind": "bruteforce" }}, "filters": {filters} }} }}]"#
		);
		let scans = expand_scan_specs(serde_json::from_str(&json)?)?;
		validate_scan_index_ids(&scans)?;
		let columns = ValueProvider::new(FILTER_TEMPLATE)?.columns();
		collect_vector_filter_fields(&scans, &columns)
	}

	#[test]
	fn filters_resolve_to_the_columns_engines_must_prepare() {
		let fields = filtered_scan(
			r#"[{ "name": "tier0", "field": "tier", "op": "eq", "value": 0 },
			    { "name": "narrow", "field": "number", "op": "lte", "value": 50 },
			    { "name": "live", "field": "status", "op": "in", "value": ["draft", "archived"] },
			    { "name": "on", "field": "active", "op": "eq", "value": true }]"#,
		)
		.unwrap();
		let kinds: Vec<(&str, FilterFieldKind)> =
			fields.iter().map(|f| (f.name.as_str(), f.kind)).collect();
		assert_eq!(
			kinds,
			vec![
				("tier", FilterFieldKind::Numeric),
				("number", FilterFieldKind::Numeric),
				("status", FilterFieldKind::Tag),
				("active", FilterFieldKind::Tag),
			]
		);
	}

	/// Indexing the filter columns of a scan with no filters would build nothing
	/// and report a variant that is not one.
	#[test]
	fn a_filter_index_needs_filters() {
		let json = r#"[{ "id": "v", "name": "v", "iterations": 1,
		   "vector_query": { "field": "e", "top_k": 10, "distance": "cosine",
		   "index_strategy": { "kind": "bruteforce" }, "filter_index": true } }]"#;
		let scans = expand_scan_specs(serde_json::from_str(json).unwrap()).unwrap();
		let columns = ValueProvider::new(FILTER_TEMPLATE).unwrap().columns();
		let err = collect_vector_filter_fields(&scans, &columns).unwrap_err().to_string();
		assert!(err.contains("filter_index") && err.contains("no `filters`"), "{err}");
	}

	/// Validate one vector scan carrying `iterative_scan`, over `strategy`.
	fn iterative_scan(strategy: &str, iterative: &str) -> Result<()> {
		let json = format!(
			r#"[{{ "id": "v", "name": "v", "iterations": 1,
			   "vector_query": {{ "field": "e", "top_k": 10, "distance": "cosine",
			   "index_strategy": {strategy}, "iterative_scan": {iterative} }} }}]"#
		);
		let scans = expand_scan_specs(serde_json::from_str(&json)?)?;
		let columns = ValueProvider::new(FILTER_TEMPLATE)?.columns();
		collect_vector_filter_fields(&scans, &columns).map(|_| ())
	}

	/// Iterative scans are an HNSW search setting: on any other strategy the
	/// variant would run the default under a tuned label.
	#[test]
	fn an_iterative_scan_needs_hnsw_and_a_usable_bound() {
		const HNSW: &str =
			r#"{ "kind": "hnsw", "m": 16, "ef_construction": 200, "ef_search": 64 }"#;
		iterative_scan(HNSW, r#"{ "mode": "relaxed_order" }"#).unwrap();
		iterative_scan(HNSW, r#"{ "mode": "strict_order", "max_scan_tuples": 40000 }"#).unwrap();
		let err = iterative_scan(r#"{ "kind": "bruteforce" }"#, r#"{ "mode": "relaxed_order" }"#)
			.unwrap_err()
			.to_string();
		assert!(err.contains("iterative_scan") && err.contains("not HNSW"), "{err}");
		let err = iterative_scan(HNSW, r#"{ "mode": "relaxed_order", "max_scan_tuples": 0 }"#)
			.unwrap_err()
			.to_string();
		assert!(err.contains("max_scan_tuples"), "{err}");
		let err =
			iterative_scan(HNSW, r#"{ "mode": "relaxed_order", "max_scan_tuples": 2147483648 }"#)
				.unwrap_err()
				.to_string();
		assert!(err.contains("max_scan_tuples"), "{err}");
		// pgvector accepts a memory multiplier from 1 to 1000.
		iterative_scan(HNSW, r#"{ "mode": "relaxed_order", "scan_mem_multiplier": 2.5 }"#).unwrap();
		for bad in ["0.5", "1001"] {
			let err = iterative_scan(
				HNSW,
				&format!(r#"{{ "mode": "relaxed_order", "scan_mem_multiplier": {bad} }}"#),
			)
			.unwrap_err()
			.to_string();
			assert!(err.contains("scan_mem_multiplier"), "{err}");
		}
		// A misspelt mode is a parse error, not a silent default.
		assert!(iterative_scan(HNSW, r#"{ "mode": "relaxed" }"#).is_err());
	}

	/// A run that a vector file cannot hold, or a KNN scan on a field that is
	/// not a top-level vector column, is refused before anything starts.
	#[test]
	fn vector_files_are_checked_before_the_run() {
		use crate::valueprovider::test::write_fbin;
		let scan = |name: &str, field: &str, count: usize| {
			let json = format!(
				r#"[{{ "id": "{name}", "name": "{name}", "iterations": 1,
				   "vector_query": {{ "field": "{field}", "top_k": 1, "distance": "cosine",
				   "index_strategy": {{ "kind": "bruteforce" }}, "holdout": {{ "count": {count} }} }} }}]"#
			);
			expand_scan_specs(serde_json::from_str(&json).unwrap()).unwrap()
		};
		let short = write_fbin("validate-short", 10, 2);
		let long = write_fbin("validate-long", 30, 2);
		let template = format!(
			r#"{{ "a": "vector_file:{}", "b": "vector_file:{}", "g": "vector:2", "d": {{ "e": "vector_file:{}" }} }}"#,
			short.display(),
			long.display(),
			short.display(),
		);
		let vp = ValueProvider::new(&template).unwrap();
		// The corpus takes one row of every file per sample, nested ones too.
		assert!(super::validate_vector_files(10, &[], &vp).is_ok());
		let err = super::validate_vector_files(11, &[], &vp).unwrap_err().to_string();
		assert!(err.contains("holds 10 rows"), "{err}");
		let nested = format!(r#"{{ "d": {{ "e": "vector_file:{}" }} }}"#, short.display());
		let nested = ValueProvider::new(&nested).unwrap();
		assert!(super::validate_vector_files(11, &[], &nested).is_err());
		// Queries come after the corpus, in the file of the scanned field only.
		assert!(super::validate_vector_files(8, &scan("a", "a", 2), &vp).is_ok());
		let err = super::validate_vector_files(8, &scan("a", "a", 3), &vp).unwrap_err().to_string();
		assert!(err.contains("need 11 rows") && err.contains("holds 10"), "{err}");
		assert!(super::validate_vector_files(8, &scan("b", "b", 22), &vp).is_ok());
		assert!(super::validate_vector_files(8, &scan("b", "b", 23), &vp).is_err());
		// A generated column beside a file takes nothing from it.
		assert!(super::validate_vector_files(10, &scan("g", "g", 1000), &vp).is_ok());
		// A nested, missing or non-vector field is refused, file or not.
		for field in ["d.e", "missing"] {
			let err = super::validate_vector_files(1, &scan("x", field, 1), &vp).unwrap_err();
			assert!(format!("{err:#}").contains("scan `x`"), "{err:#}");
		}
		let plain = ValueProvider::new(r#"{ "n": "int", "g": "vector:2" }"#).unwrap();
		let err = super::validate_vector_files(1, &scan("x", "n", 1), &plain).unwrap_err();
		assert!(format!("{err:#}").contains("not a `vector:<dim>`"), "{err:#}");
		for p in [short, long] {
			std::fs::remove_file(p).unwrap();
		}
	}

	/// Two predicates on one column need that column prepared once, not twice —
	/// a duplicate would declare the same RediSearch attribute again and fail
	/// the index build.
	#[test]
	fn a_column_filtered_twice_is_prepared_once() {
		let fields = filtered_scan(
			r#"[{ "name": "a", "field": "number", "op": "lte", "value": 50 },
			    { "name": "b", "field": "number", "op": "lte", "value": 500 }]"#,
		)
		.unwrap();
		assert_eq!(fields.len(), 1);
		assert_eq!(fields[0].name, "number");
	}

	#[test]
	fn no_filters_means_nothing_to_prepare() {
		assert!(filtered_scan("[]").unwrap().is_empty());
	}

	#[test]
	fn rejects_filters_that_cannot_be_measured() {
		// A column the schema does not have.
		assert!(
			filtered_scan(r#"[{ "name": "a", "field": "nope", "op": "eq", "value": 1 }]"#).is_err()
		);
		// A column type with no agreed cross-engine comparison.
		assert!(
			filtered_scan(r#"[{ "name": "a", "field": "created_at", "op": "eq", "value": "x" }]"#)
				.is_err()
		);
		// The vector column itself.
		assert!(
			filtered_scan(r#"[{ "name": "a", "field": "e", "op": "eq", "value": 1 }]"#).is_err()
		);
		// Ordering a label.
		assert!(
			filtered_scan(r#"[{ "name": "a", "field": "status", "op": "gt", "value": "d" }]"#)
				.is_err()
		);
		// Two legs that would be indistinguishable in the results table.
		assert!(
			filtered_scan(
				r#"[{ "name": "same", "field": "tier", "op": "eq", "value": 0 },
				    { "name": "same", "field": "tier", "op": "eq", "value": 1 }]"#
			)
			.is_err()
		);
	}

	/// A scalar keeps its old meaning: one timed leg.
	#[test]
	fn search_param_accepts_a_scalar() {
		let scans = vector_scan_spec(
			r#"{ "kind": "hnsw", "m": 16, "ef_construction": 200, "ef_search": 64 }"#,
		)
		.unwrap();
		let vq = scans[0].vector_query.as_ref().unwrap();
		assert_eq!(vq.index_strategy.search_values(), vec![64]);
		assert_eq!(vq.index_strategy.search_value(), 64);
	}

	/// A list is the sweep: several legs over one index build.
	#[test]
	fn search_param_accepts_a_sweep() {
		let scans = vector_scan_spec(
			r#"{ "kind": "hnsw", "m": 16, "ef_construction": 200, "ef_search": [16, 32, 64] }"#,
		)
		.unwrap();
		let vq = scans[0].vector_query.as_ref().unwrap();
		assert_eq!(vq.index_strategy.search_values(), vec![16, 32, 64]);
	}

	/// Adapters must only ever see a resolved strategy, and pinning a value must
	/// leave the build parameters alone — the whole point is one shared build.
	#[test]
	fn pinning_a_sweep_value_preserves_build_parameters() {
		let scans = vector_scan_spec(
			r#"{ "kind": "hnsw", "m": 16, "ef_construction": 200, "ef_search": [16, 64] }"#,
		)
		.unwrap();
		let strategy = &scans[0].vector_query.as_ref().unwrap().index_strategy;
		let pinned = strategy.with_search_value(64);
		assert_eq!(pinned.search_values(), vec![64]);
		let VectorIndexStrategy::Hnsw {
			m,
			ef_construction,
			..
		} = pinned
		else {
			panic!("expected an HNSW strategy");
		};
		assert_eq!((m, ef_construction), (16, 200));
	}

	#[test]
	fn diskann_sweeps_l_search() {
		let scans = vector_scan_spec(
			r#"{ "kind": "diskann", "degree": 64, "l_build": 100, "alpha": 1.2,
			   "l_search": [50, 100] }"#,
		)
		.unwrap();
		let vq = scans[0].vector_query.as_ref().unwrap();
		assert_eq!(vq.index_strategy.search_values(), vec![50, 100]);
	}

	#[test]
	fn bruteforce_has_no_search_parameter() {
		let scans = vector_scan_spec(r#"{ "kind": "bruteforce" }"#).unwrap();
		let vq = scans[0].vector_query.as_ref().unwrap();
		assert!(vq.index_strategy.search_values().is_empty());
	}

	#[test]
	fn search_param_rejects_unusable_values() {
		// Empty list: would expand to no legs at all.
		assert!(
			vector_scan_spec(
				r#"{ "kind": "hnsw", "m": 16, "ef_construction": 200, "ef_search": [] }"#
			)
			.is_err()
		);
		// Zero is not a search budget.
		assert!(
			vector_scan_spec(
				r#"{ "kind": "hnsw", "m": 16, "ef_construction": 200, "ef_search": [64, 0] }"#
			)
			.is_err()
		);
		// Narrower than k cannot return k neighbours.
		assert!(
			vector_scan_spec(
				r#"{ "kind": "hnsw", "m": 16, "ef_construction": 200, "ef_search": [4] }"#
			)
			.is_err()
		);
	}

	/// The override has to survive `runs` expansion, or a multi-run scan would
	/// silently fall back to the CLI concurrency on every leg but the first.
	#[test]
	fn scan_concurrency_override_expands_to_every_run() {
		let json = r#"[{ "id": "s", "clients": 1, "threads": 2,
		   "runs": [{ "name": "a" }, { "name": "b" }] }]"#;
		let scans = expand_scan_specs(serde_json::from_str(json).unwrap()).unwrap();
		assert_eq!(scans.len(), 2);
		for scan in &scans {
			assert_eq!(scan.clients, Some(1));
			assert_eq!(scan.threads, Some(2));
		}
	}

	/// Omitting it means "use the CLI settings", which is what every existing
	/// config does.
	/// Zero workers would report a result for iterations that never ran.
	#[test]
	fn scan_concurrency_override_rejects_zero() {
		for bad in [
			r#"[{ "id": "s", "name": "a", "threads": 0 }]"#,
			r#"[{ "id": "s", "name": "a", "clients": 0 }]"#,
		] {
			let scans = expand_scan_specs(serde_json::from_str(bad).unwrap()).unwrap();
			assert!(validate_scan_index_ids(&scans).is_err(), "should have rejected {bad}");
		}
	}

	#[test]
	fn scan_concurrency_override_defaults_to_unset() {
		let json = r#"[{ "id": "s", "name": "a" }]"#;
		let scans = expand_scan_specs(serde_json::from_str(json).unwrap()).unwrap();
		assert_eq!(scans[0].clients, None);
		assert_eq!(scans[0].threads, None);
	}

	fn test(database: Database, key: KeyType, random: bool) -> Result<()> {
		test_split(database, key, random, 10000, RunMode::All, ".crud-bench-data")
	}

	fn test_split(
		database: Database,
		key: KeyType,
		random: bool,
		samples: u32,
		mode: RunMode,
		data_dir: &str,
	) -> Result<()> {
		run(Args {
			corpus_seed: None,
			ground_truth_cache: ".crud-bench-gt".to_string(),
			vector_warmup_seconds: 30,
			mode,
			data_dir: data_dir.to_string(),
			measurement_time: 0.2,
			warmup_time: 0.1,
			min_iterations: 2,
			max_iterations: 1000,
			image: None,
			name: None,
			database,
			privileged: false,
			endpoint: None,
			blocking: 5,
			workers: 5,
			clients: 2,
			threads: 2,
			samples,
			sync: false,
			operation_timeout: 300,
			persisted: false,
			optimised: false,
			color: ColorChoice::Never,
			random,
			key,
			config: format!("{}/config/test.toml", env!("CARGO_MANIFEST_DIR")),
			show_sample: false,
			pid: None,
			store_results: false,
			storage_endpoint: "ws://localhost:8000".to_string(),
			skip_scans: false,
			skip_batches: false,
			skip_indexes: false,
			emit_phase_markers: false,
		})
	}

	/// A load run leaves the dataset behind and a separate query run reads and
	/// scans it without recreating anything; the scans' `expect` cardinalities
	/// only hold if every loaded row survived.
	#[test]
	#[serial]
	fn a_query_run_reads_what_a_load_run_left() -> Result<()> {
		let dir = std::env::temp_dir().join(format!("crud-bench-split-{}", std::process::id()));
		let _ = std::fs::remove_dir_all(&dir);
		let dir = dir.to_str().unwrap().to_string();
		// A query run with nothing loaded is refused.
		assert!(
			test_split(Database::Fjall, KeyType::Integer, false, 2000, RunMode::Query, &dir)
				.is_err()
		);
		test_split(Database::Fjall, KeyType::Integer, false, 2000, RunMode::Load, &dir)?;
		// The same dataset can be queried repeatedly.
		test_split(Database::Fjall, KeyType::Integer, false, 2000, RunMode::Query, &dir)?;
		test_split(Database::Fjall, KeyType::Integer, false, 2000, RunMode::Query, &dir)?;
		// A run configured for a different dataset is refused.
		let mismatch =
			test_split(Database::Fjall, KeyType::Integer, false, 3000, RunMode::Query, &dir);
		assert!(format!("{:#}", mismatch.unwrap_err()).contains("samples"));
		// Only an `all` run cleans up after itself.
		test_split(Database::Fjall, KeyType::Integer, false, 2000, RunMode::All, &dir)?;
		assert!(!std::path::Path::new("fjall").exists());
		let _ = std::fs::remove_dir_all(&dir);
		let _ = std::fs::remove_dir_all("fjall");
		Ok(())
	}

	/// In-memory stores cannot hold a dataset between processes.
	#[test]
	fn memory_stores_refuse_a_split_run() {
		let err = test_split(Database::Map, KeyType::Integer, false, 10, RunMode::Load, ".x")
			.unwrap_err();
		assert!(format!("{err:#}").contains("in-process memory store"));
	}

	#[test]
	#[serial]
	fn test_integer_ordered() -> Result<()> {
		test(Database::Map, KeyType::Integer, false)
	}

	#[test]
	#[serial]
	fn test_integer_unordered_dry() -> Result<()> {
		test(Database::Dry, KeyType::Integer, true)
	}

	#[test]
	#[serial]
	fn test_integer_unordered_map() -> Result<()> {
		test(Database::Map, KeyType::Integer, true)
	}

	#[test]
	#[serial]
	fn test_string26_ordered() -> Result<()> {
		test(Database::Map, KeyType::String26, false)
	}

	#[test]
	#[serial]
	fn test_string26_unordered() -> Result<()> {
		test(Database::Map, KeyType::String26, true)
	}

	#[test]
	#[serial]
	fn test_string90_ordered() -> Result<()> {
		test(Database::Map, KeyType::String90, false)
	}

	#[test]
	#[serial]
	fn test_string90_unordered() -> Result<()> {
		test(Database::Map, KeyType::String90, true)
	}

	#[test]
	#[serial]
	fn test_string250_ordered() -> Result<()> {
		test(Database::Map, KeyType::String250, false)
	}

	#[test]
	#[serial]
	fn test_string250_unordered() -> Result<()> {
		test(Database::Map, KeyType::String250, true)
	}

	#[test]
	#[serial]
	fn test_string506_ordered() -> Result<()> {
		test(Database::Map, KeyType::String506, false)
	}

	#[test]
	#[serial]
	fn test_string506_unordered_map() -> Result<()> {
		test(Database::Map, KeyType::String506, true)
	}

	#[test]
	#[serial]
	fn test_string506_unordered_dry() -> Result<()> {
		test(Database::Dry, KeyType::String506, true)
	}

	#[test]
	fn scan_spec_name_only() -> Result<()> {
		let specs: Vec<super::ScanSpec> = serde_json::from_str(
			r#"[{"id":"spec_a","name":"a","iterations":1,"projection":"ID"}]"#,
		)?;
		let scans = super::expand_scan_specs(specs)?;
		assert_eq!(scans.len(), 1);
		assert_eq!(scans[0].name, "a");
		assert_eq!(scans[0].id, "spec_a");
		assert_eq!(scans[0].spec_group, 0);
		assert!(!scans[0].multi_run_spec);
		Ok(())
	}

	#[test]
	fn scan_spec_runs_expand() -> Result<()> {
		let specs: Vec<super::ScanSpec> = serde_json::from_str(
			r#"[{"id":"spec_runs","runs":[{"name":"x","projection":"FULL"},{"name":"y","projection":"COUNT"}],"iterations":2}]"#,
		)?;
		let scans = super::expand_scan_specs(specs)?;
		assert_eq!(scans.len(), 2);
		assert_eq!(scans[0].name, "x");
		assert_eq!(scans[1].name, "y");
		assert_eq!(scans[0].id, "spec_runs");
		assert_eq!(scans[1].id, "spec_runs");
		assert_eq!(scans[0].spec_group, 0);
		assert_eq!(scans[1].spec_group, 0);
		assert!(scans[0].multi_run_spec);
		assert!(scans[1].multi_run_spec);
		Ok(())
	}

	#[test]
	fn scan_spec_groups_increment() -> Result<()> {
		let specs: Vec<super::ScanSpec> = serde_json::from_str(
			r#"[{"id":"ga","name":"a","iterations":1,"projection":"ID"},{"id":"gb","name":"b","iterations":1,"projection":"ID"}]"#,
		)?;
		let scans = super::expand_scan_specs(specs)?;
		assert_eq!(scans.len(), 2);
		assert_eq!(scans[0].spec_group, 0);
		assert_eq!(scans[1].spec_group, 1);
		assert!(!scans[0].multi_run_spec);
		assert!(!scans[1].multi_run_spec);
		Ok(())
	}

	#[test]
	fn scan_spec_single_run_array_not_multi() -> Result<()> {
		let specs: Vec<super::ScanSpec> = serde_json::from_str(
			r#"[{"id":"one","runs":[{"name":"only","projection":"FULL"}],"iterations":1}]"#,
		)?;
		let scans = super::expand_scan_specs(specs)?;
		assert_eq!(scans.len(), 1);
		assert!(!scans[0].multi_run_spec);
		Ok(())
	}

	#[test]
	fn scan_spec_name_and_runs_rejected() {
		let specs: Vec<super::ScanSpec> = serde_json::from_str(
			r#"[{"id":"z","name":"a","runs":[{"name":"b","projection":"FULL"}]}]"#,
		)
		.unwrap();
		assert!(super::expand_scan_specs(specs).is_err());
	}

	#[test]
	fn scan_spec_json_requires_id_field() {
		let err = serde_json::from_str::<Vec<super::ScanSpec>>(
			r#"[{"name":"x","iterations":1,"projection":"ID"}]"#,
		);
		assert!(err.is_err());
	}

	#[test]
	fn scan_spec_rejects_whitespace_id() {
		let specs: Vec<super::ScanSpec> =
			serde_json::from_str(r#"[{"id":"   ","name":"x","iterations":1,"projection":"ID"}]"#)
				.unwrap();
		assert!(super::expand_scan_specs(specs).is_err());
	}

	#[test]
	fn scan_with_index_ok_when_id_present() {
		let specs: Vec<super::ScanSpec> = serde_json::from_str(
			r#"[{"id":"x","name":"y","iterations":1,"with_index":{"fields":["n"]}}]"#,
		)
		.unwrap();
		let scans = super::expand_scan_specs(specs).unwrap();
		assert!(super::validate_scan_index_ids(&scans).is_ok());
	}

	#[test]
	fn scan_with_index_rejects_empty_fields_without_fieldless_type() {
		let specs: Vec<super::ScanSpec> =
			serde_json::from_str(r#"[{"id":"x","name":"y","iterations":1,"with_index":{}}]"#)
				.unwrap();
		let scans = super::expand_scan_specs(specs).unwrap();
		let err = super::validate_scan_index_ids(&scans).unwrap_err();
		assert!(err.to_string().contains("with_index.fields must be non-empty"));
	}

	#[test]
	fn scan_with_index_allows_empty_fields_for_count() {
		let specs: Vec<super::ScanSpec> = serde_json::from_str(
			r#"[{"id":"x","name":"y","iterations":1,"with_index":{"index_type":"count"}}]"#,
		)
		.unwrap();
		let scans = super::expand_scan_specs(specs).unwrap();
		assert!(super::validate_scan_index_ids(&scans).is_ok());
	}

	#[test]
	fn scan_with_index_rejects_fields_for_count() {
		let specs: Vec<super::ScanSpec> = serde_json::from_str(
			r#"[{"id":"x","name":"y","iterations":1,"with_index":{"index_type":"count","fields":["n"]}}]"#,
		)
		.unwrap();
		let scans = super::expand_scan_specs(specs).unwrap();
		let err = super::validate_scan_index_ids(&scans).unwrap_err();
		assert!(err.to_string().contains("takes no `fields`"));
	}

	#[test]
	fn scan_spec_with_writes_rejects_single_object() {
		let err = serde_json::from_str::<Vec<super::ScanSpec>>(
			r#"[{"id":"w","name":"n","iterations":1,"with_writes":{"ratio":0.2}}]"#,
		);
		assert!(err.is_err());
	}

	/// A key at the wrong nesting level used to be dropped in silence, so the
	/// run reported a number for a configuration nobody had written. `samples`
	/// is the real case: it sat on `count_count_idx` in two shipped configs,
	/// was ignored, and that leg ran `--samples` iterations while the `count`
	/// leg it is meant to be compared against ran the configured 10 or 1000.
	#[test]
	fn scan_spec_rejects_an_unknown_key() {
		let err = serde_json::from_str::<Vec<super::ScanSpec>>(
			r#"[{"id":"x","name":"y","samples":1000}]"#,
		)
		.unwrap_err()
		.to_string();
		assert!(err.contains("samples"), "error should name the offending key, got: {err}");
	}

	/// The same guard one level down, where the original report came from.
	#[test]
	fn scan_run_rejects_an_unknown_key() {
		let err = serde_json::from_str::<Vec<super::ScanSpec>>(
			r#"[{"id":"x","runs":[{"name":"a","nonsense":1}]}]"#,
		)
		.unwrap_err()
		.to_string();
		assert!(err.contains("nonsense"), "error should name the offending key, got: {err}");
	}

	/// Vector specs are the ones whose knobs are easiest to misplace, and a
	/// dropped knob there produces a plausible-looking recall/latency pair for
	/// parameters that were never applied.
	#[test]
	fn vector_query_spec_rejects_an_unknown_key() {
		let err = serde_json::from_str::<Vec<super::ScanSpec>>(
			r#"[{"id":"v","name":"v","vector_query":{"field":"e","top_k":10,
			   "distance":"cosine","index_strategy":{"kind":"bruteforce"},
			   "tie_epsilion":0.01}}]"#,
		)
		.unwrap_err()
		.to_string();
		assert!(err.contains("tie_epsilion"), "error should name the typo, got: {err}");
	}

	/// A misspelled knob inside an index strategy must not fall back to the
	/// default: `ef_construction` silently defaulting would make an HNSW build
	/// unreproducible while still reporting numbers.
	#[test]
	fn index_strategy_rejects_an_unknown_key() {
		let err = serde_json::from_str::<Vec<super::ScanSpec>>(
			r#"[{"id":"v","name":"v","vector_query":{"field":"e","top_k":10,
			   "distance":"cosine","index_strategy":{"kind":"hnsw","m":16,
			   "ef_construction":200,"ef_search":64,"efc":200}}}]"#,
		)
		.unwrap_err()
		.to_string();
		assert!(err.contains("efc"), "error should name the offending key, got: {err}");
	}

	/// One iteration count cannot serve a `runs` array that mixes a full-scan
	/// leg with graph-index legs, so a run may set its own.
	#[test]
	fn run_level_iterations_overrides_the_spec() {
		let specs: Vec<super::ScanSpec> = serde_json::from_str(
			r#"[{"id":"s","iterations":1000,
			   "runs":[{"name":"exact","iterations":50},{"name":"graph"}]}]"#,
		)
		.unwrap();
		let scans = super::expand_scan_specs(specs).unwrap();
		assert_eq!(scans.len(), 2);
		assert_eq!(scans[0].iterations, Some(50), "run-level value should win");
		assert_eq!(scans[1].iterations, Some(1000), "unset run should inherit the spec");
	}

	#[test]
	fn scan_spec_with_writes_vec() {
		let specs: Vec<super::ScanSpec> = serde_json::from_str(
			r#"[{"id":"w","name":"n","iterations":1,"with_writes":[{"ratio":0.1},{"ratio":0.5}]}]"#,
		)
		.unwrap();
		let scans = super::expand_scan_specs(specs).unwrap();
		assert_eq!(scans[0].with_writes.len(), 2);
		assert!((scans[0].with_writes[0].ratio - 0.1).abs() < 1e-9);
		assert!((scans[0].with_writes[1].ratio - 0.5).abs() < 1e-9);
	}
	#[test]
	fn skip_indexes_keeps_only_index_free_bruteforce_vector_scans() {
		let specs: Vec<super::ScanSpec> = serde_json::from_str(
			r#"[{"id":"vector","runs":[{"name":"bruteforce","vector_query":{"field":"embedding","top_k":10,"distance":"cosine","index_strategy":{"kind":"bruteforce"}}},{"name":"hnsw","vector_query":{"field":"embedding","top_k":10,"distance":"cosine","index_strategy":{"kind":"hnsw","m":16,"ef_construction":200,"ef_search":64}}},{"name":"diskann","vector_query":{"field":"embedding","top_k":10,"distance":"cosine","index_strategy":{"kind":"diskann","degree":64,"l_build":100,"alpha":1.2,"l_search":100}}}]}]"#,
		)
		.unwrap();
		let mut scans = super::expand_scan_specs(specs).unwrap();

		super::skip_index_operations(&mut scans, Database::Dry);

		assert_eq!(scans.len(), 1);
		assert_eq!(scans[0].name, "bruteforce");
	}

	/// A filter index is a physical index whatever the vector strategy, so a
	/// bruteforce scan that asks for one goes with the other index builds.
	#[test]
	fn skip_indexes_removes_scans_that_index_their_filter_columns() {
		let specs: Vec<super::ScanSpec> = serde_json::from_str(
			r#"[{"id":"vector","runs":[{"name":"plain","vector_query":{"field":"embedding","top_k":10,"distance":"cosine","index_strategy":{"kind":"bruteforce"},"filters":[{"name":"n","field":"number","op":"lte","value":50}]}},{"name":"indexed","vector_query":{"field":"embedding","top_k":10,"distance":"cosine","index_strategy":{"kind":"bruteforce"},"filters":[{"name":"n","field":"number","op":"lte","value":50}],"filter_index":true}}]}]"#,
		)
		.unwrap();
		let mut scans = super::expand_scan_specs(specs).unwrap();

		super::skip_index_operations(&mut scans, Database::Dry);

		assert_eq!(scans.len(), 1);
		assert_eq!(scans[0].name, "plain");
	}

	#[cfg(feature = "redis")]
	#[test]
	fn skip_indexes_removes_redis_bruteforce_vector_scans() {
		let specs: Vec<super::ScanSpec> = serde_json::from_str(
			r#"[{"id":"vector","name":"bruteforce","vector_query":{"field":"embedding","top_k":10,"distance":"cosine","index_strategy":{"kind":"bruteforce"}}}]"#,
		)
		.unwrap();
		let mut scans = super::expand_scan_specs(specs).unwrap();

		super::skip_index_operations(&mut scans, Database::Redis);

		assert!(scans.is_empty());
	}

	#[test]
	fn skip_indexes_marks_explicit_indexes_as_skipped() {
		let specs: Vec<super::ScanSpec> = serde_json::from_str(
			r#"[{"id":"indexed","name":"indexed scan","with_index":{"fields":["number"]}}]"#,
		)
		.unwrap();
		let mut scans = super::expand_scan_specs(specs).unwrap();

		super::skip_index_operations(&mut scans, Database::Dry);

		assert_eq!(scans.len(), 1);
		assert!(scans[0].with_index.as_ref().unwrap().skip);
	}

	#[test]
	fn spatial_config_parses_and_validates() -> Result<()> {
		let path = format!("{}/config/spatial.toml", env!("CARGO_MANIFEST_DIR"));
		let bench_toml = super::load_bench_toml(&path)?;
		let value_json = serde_json::to_string(&bench_toml.value)?;
		let vp = super::ValueProvider::new(&value_json)?;
		let scans = super::expand_scan_specs(bench_toml.scans)?;
		super::validate_scan_index_ids(&scans)?;
		super::validate_spatial_indexes(&scans, &vp.columns())?;
		super::collect_vector_filter_fields(&scans, &vp.columns())?;
		let mut saw_vector_knn = false;
		for scan in &scans {
			if scan.vector_query.is_some() {
				saw_vector_knn = true;
				continue;
			}
			let cond = scan
				.condition
				.as_ref()
				.ok_or_else(|| anyhow::anyhow!("scan `{}` missing condition", scan.name))?;
			assert!(cond.surrealdb.is_some(), "scan `{}` missing surrealdb condition", scan.name);
			assert!(cond.postgres.is_some(), "scan `{}` missing postgres condition", scan.name);
			assert!(cond.mongodb.is_some(), "scan `{}` missing mongodb condition", scan.name);
		}
		assert!(saw_vector_knn, "spatial.toml should include spatial + vector KNN legs");
		Ok(())
	}

	#[test]
	fn spatial_index_validation_rejects_invalid_configs() -> Result<()> {
		let vp = super::ValueProvider::new(
			r#"{"status":"string_enum:a,b","location":"point","other_pt":"point"}"#,
		)?;
		let cols = vp.columns();

		// Reject unique = true on spatial index
		let specs: Vec<super::ScanSpec> = serde_json::from_str(
			r#"[{"id":"s","name":"s","with_index":{"fields":["location"],"index_type":"spatial","unique":true}}]"#,
		)?;
		let scans = super::expand_scan_specs(specs)?;
		assert!(super::validate_scan_index_ids(&scans).is_err());

		// Reject non-point trailing field
		let specs: Vec<super::ScanSpec> = serde_json::from_str(
			r#"[{"id":"s","name":"s","with_index":{"fields":["status"],"index_type":"spatial"}}]"#,
		)?;
		let scans = super::expand_scan_specs(specs)?;
		assert!(super::validate_spatial_indexes(&scans, &cols).is_err());

		// Reject point in prefix position
		let specs: Vec<super::ScanSpec> = serde_json::from_str(
			r#"[{"id":"s","name":"s","with_index":{"fields":["other_pt","location"],"index_type":"spatial"}}]"#,
		)?;
		let scans = super::expand_scan_specs(specs)?;
		assert!(super::validate_spatial_indexes(&scans, &cols).is_err());

		// Reject unknown field
		let specs: Vec<super::ScanSpec> = serde_json::from_str(
			r#"[{"id":"s","name":"s","with_index":{"fields":["missing","location"],"index_type":"spatial"}}]"#,
		)?;
		let scans = super::expand_scan_specs(specs)?;
		assert!(super::validate_spatial_indexes(&scans, &cols).is_err());

		Ok(())
	}
}
