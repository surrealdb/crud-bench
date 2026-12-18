//! Serializable benchmark outcomes: CRUD/scan/batch metrics, terminal tables, CSV, and HTML charts.

use crate::resources;
use crate::system::SystemInfo;
use crate::util::format_duration;
use crate::value::BenchValue;
use crate::vectorgt::RecallSummary;
use bytesize::ByteSize;
use comfy_table::modifiers::UTF8_ROUND_CORNERS;
use comfy_table::presets::UTF8_FULL;
use comfy_table::{Attribute, Cell, CellAlignment, Color, ContentArrangement, Table};
use csv::Writer;
use hdrhistogram::Histogram;
use serde::Serialize;
use serde_json::Value;
use std::fmt::{Display, Formatter};
use std::process;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use sysinfo::{
	DiskUsage, LoadAvg, Pid, Process, ProcessRefreshKind, ProcessesToUpdate, RefreshKind, System,
};
use tokio::task::JoinHandle;
// The harness's clock, so a phase's duration is measured on the same one as
// the window it ran in.
use tokio::time::Instant;

/// Static inputs echoed in JSON results for reproducibility (CLI snapshot).
#[derive(Clone, Serialize)]
pub(crate) struct BenchmarkMetadata {
	/// Row count for core CRUD phases.
	pub(crate) samples: u32,
	/// Concurrent datastore connections.
	pub(crate) clients: u32,
	/// Worker tasks per client.
	pub(crate) threads: u32,
	/// Stringified [`crate::KeyType`].
	pub(crate) key_type: String,
	/// Whether primary keys were generated in random order.
	pub(crate) random: bool,
	/// Durability / fsync expectations where applicable.
	pub(crate) sync: bool,
	/// Redis-family append-only / persistence toggles.
	pub(crate) persisted: bool,
	/// Tuned server settings vs defaults where supported.
	pub(crate) optimised: bool,
	/// Corpus seed the run generated its rows from, when one was set.
	///
	/// Without it a stored result cannot say which dataset produced it, which
	/// defeats the point of seeding: two results are only comparable if they
	/// were measured against the same corpus, and vector ground truth is keyed
	/// on this value.
	#[serde(skip_serializing_if = "Option::is_none")]
	pub(crate) corpus_seed: Option<u64>,
	/// Digest of the `[value]` template the corpus was generated from.
	///
	/// The seed alone does not identify a corpus: the template decides what
	/// each row contains, so the same seed against a changed embedding
	/// generator or dimension produces different vectors and a different answer
	/// key. `vectorgt::Request::fingerprint` already folds the template in for
	/// exactly that reason, but a result file recorded only the seed, leaving
	/// two such runs looking comparable.
	pub(crate) template_digest: Option<String>,
	/// What an index build row measures in this file.
	///
	/// Always [`INDEX_BUILD_TIMING`] now. Files written before build rows were
	/// timed until the index is queryable lack the field, and their build rows
	/// measured only the engine's build call — for an engine that finishes in
	/// the background, a small and non-comparable fraction of the build. The
	/// comparison viewer treats a mix of the two as a mismatch rather than
	/// placing one definition's number beside the other's.
	pub(crate) index_build_timing: &'static str,
	/// The process the CPU, memory and disk columns were sampled from.
	///
	/// Files written before this field always sampled the crud-bench client,
	/// which for a networked database is not the database.
	pub(crate) resources: Option<crate::resources::ResourceTarget>,
}

/// Value of [`BenchmarkMetadata::index_build_timing`]: build rows run from the
/// build call until the index serves at index speed.
pub(crate) const INDEX_BUILD_TIMING: &str = "until_queryable";

/// Full benchmark output: timings per phase plus one representative generated [`BenchValue`].
#[derive(Serialize)]
pub(crate) struct BenchmarkResult {
	/// Display name of the datastore under test.
	pub(crate) database: Option<String>,
	/// Host snapshot (CPU, memory, disks) when collected.
	pub(crate) system: Option<SystemInfo>,
	/// CLI parameters snapshot ([`BenchmarkMetadata`]).
	pub(crate) metadata: Option<BenchmarkMetadata>,
	/// Single-record insert phase.
	pub(crate) creates: Option<OperationResult>,
	/// Single-record read phase.
	pub(crate) reads: Option<OperationResult>,
	/// Single-record update phase.
	pub(crate) updates: Option<OperationResult>,
	/// One entry per configured scan id (possibly multiple timed legs inside [`ScanResult::runs`]).
	pub(crate) scans: Vec<ScanResult>,
	/// `(batch_case_name, timed_iterations, records_per_batch, histogram_metrics_or_skip)`.
	pub(crate) batches: Vec<(String, u32, usize, Option<OperationResult>)>,
	/// Single-record delete phase.
	pub(crate) deletes: Option<OperationResult>,
	/// Example document produced by the value template (for inspection / stored results).
	#[serde(serialize_with = "serialize_sample")]
	pub(crate) sample: BenchValue,
}

/// Serialise a [`BenchValue`] through its JSON adapter so JSON consumers see the
/// canonical representation (UUIDs/datetimes/decimals as strings) regardless of
/// the in-memory variant.
fn serialize_sample<S>(value: &BenchValue, serializer: S) -> Result<S::Ok, S::Error>
where
	S: serde::Serializer,
{
	let json: Value = value.to_json();
	json.serialize(serializer)
}

/// Tags each timed scan leg for JSON consumers (`kind` discriminators).
#[derive(Debug, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum ScanWorkload {
	/// Pure read/query workload.
	Read,
	/// Read path plus compensating writes at this percentage of iterations.
	ReadWrite {
		write_ratio_percent: u32,
	},
}

/// One timed scan leg (read-only or read+writes, with or without a physical index).
#[derive(Serialize)]
pub(crate) struct ScanRun {
	/// Pure read vs read+writes ([`ScanWorkload`]).
	pub workload: ScanWorkload,
	/// Whether this leg used the indexed query path (vs table scan).
	pub indexed: bool,
	/// Latency histogram + resource stats; [`None`] when the backend skipped the leg.
	#[serde(skip_serializing_if = "Option::is_none")]
	pub result: Option<OperationResult>,
	/// Distinguishes legs of a parameter sweep, e.g. `ef_search = 64`. `None`
	/// for a scan that ran once, which is every non-swept leg.
	#[serde(skip_serializing_if = "Option::is_none")]
	pub label: Option<String>,
}

/// Normalised `with_writes.ratio` for labels and serialised results.
pub(crate) fn writes_ratio_percent(spec: &crate::ScanWithWrites) -> u32 {
	(spec.ratio.clamp(0.0, 1.0) * 100.0).round() as u32
}

/// Table row title for a scan leg (matches `[S]can` markers in stdout tables).
pub(crate) fn scan_run_row_label(id: &str, name: &str, scan: &ScanResult, run: &ScanRun) -> String {
	// A windowed scan's count differs run to run, so its row is keyed on the
	// window; a fixed count keeps the label it always had.
	let iterations = match scan.measurement_secs {
		Some(secs) => format!("{secs}s"),
		None => scan.iterations.to_string(),
	};
	let index_slug = if run.indexed {
		"indexed"
	} else {
		"no-index"
	};
	let mid = match &run.workload {
		ScanWorkload::Read => format!("reads - {index_slug}"),
		ScanWorkload::ReadWrite {
			write_ratio_percent: p,
		} => format!("reads+writes ({p}%) - {index_slug}"),
	};
	match &run.label {
		Some(label) => format!("[S]can · {id} · {name} · {label} - {mid} ({iterations})"),
		None => format!("[S]can · {id} · {name} - {mid} ({iterations})"),
	}
}

impl ScanRun {
	/// Short label for charts (query text + leg description).
	pub(crate) fn chart_label(&self, query: &str) -> String {
		let query = match &self.label {
			Some(label) => &format!("{query} · {label}"),
			None => query,
		};
		let index_slug = if self.indexed {
			"indexed"
		} else {
			"no-index"
		};
		match &self.workload {
			ScanWorkload::Read => format!("{query} - reads - {index_slug}"),
			ScanWorkload::ReadWrite {
				write_ratio_percent: p,
			} => format!("{query} - reads+writes ({p}%) - {index_slug}"),
		}
	}
}

#[derive(Serialize)]
/// Aggregated timings for one logical scan benchmark (`id`) including index ops when applicable.
pub(crate) struct ScanResult {
	/// Stable scan identifier from config.
	pub(crate) id: String,
	/// Human-readable scan title.
	pub(crate) name: String,
	/// Iterations a timed scan leg ran: the configured count when fixed, else the
	/// most any leg recorded within its window.
	pub(crate) iterations: u32,
	/// Window the scan legs were measured over, when no fixed count was set.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub(crate) measurement_secs: Option<f64>,
	/// Index creation phase when an indexed leg exists.
	pub(crate) index_build: Option<OperationResult>,
	/// Index teardown phase.
	pub(crate) index_remove: Option<OperationResult>,
	/// Timed scan legs in benchmark order (baseline → optional write-mix → indexed variants).
	pub(crate) runs: Vec<ScanRun>,
	/// The vector query this scan was scored against, when it is a KNN scan.
	///
	/// `recall` is a number whose meaning depends entirely on this: `top_k`,
	/// the distance metric, the holdout the queries came from and the tie
	/// tolerance all decide what counts as a correct answer. Two results under
	/// the same scan id but a different spec hold recall figures measured
	/// against different questions, and without this the file cannot say so -
	/// nor reproduce what `recall@k` meant.
	#[serde(skip_serializing_if = "Option::is_none")]
	pub(crate) vector_query: Option<crate::VectorQuerySpec>,
	/// Clients this scan's timed legs actually ran at, after any per-scan
	/// override and the cap at the pool size.
	///
	/// The run's metadata records the CLI settings, which a scan may override —
	/// `config/vector.toml` runs its legs at 1x1 by default. Without this, a
	/// scan run at 1x1 is indistinguishable in the results from one run at
	/// 12x24, and those measure very different things: the same KNN query timed
	/// 0.4ms at one client and roughly 1500ms at sixty-four.
	pub(crate) clients: u32,
	/// Threads per client this scan's timed legs actually ran at.
	pub(crate) threads: u32,
}

/// Column titles for the ASCII summary table ([`BenchmarkResult`]'s [`Display`] impl).
const HEADERS: [&str; 15] = [
	"Test",
	"Total time",
	"Mean",
	"Max",
	"99th",
	"95th",
	"Min",
	"Recall",
	"Failed",
	"Filter",
	"OPS",
	"CPU",
	"Memory",
	"Reads",
	"Writes",
];

/// Extended columns for CSV export (extra quantiles + load averages).
const CSV_HEADERS: [&str; 29] = [
	"Test",
	"Total time",
	"Mean",
	"Max",
	"99th",
	"95th",
	"75th",
	"50th",
	"25th",
	"1st",
	"Min",
	"IQR",
	"Recall_mean",
	"Recall_p5",
	"Recall_min",
	"Failed_queries",
	"Failure_rate",
	"Filter_selectivity",
	"OPS",
	"CPU_avg",
	"CPU_min",
	"CPU_max",
	"Memory_peak",
	"Memory_avg",
	"Reads",
	"Writes",
	"System load",
	"System load (1m/5m/15m)",
	"Build_returned",
];

/// Placeholder cells when a phase was skipped or unsupported.
const SKIP: [&str; 14] = ["-"; 14];
/// Placeholder row for wide CSV rows.
const CSV_SKIP: [&str; 28] = ["-"; 28];

/// ASCII summary table matching [`HEADERS`] (used by CLI stdout).
impl Display for BenchmarkResult {
	fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
		let mut table = Table::new();
		table
			.load_preset(UTF8_FULL)
			.apply_modifier(UTF8_ROUND_CORNERS)
			.set_content_arrangement(ContentArrangement::Dynamic);
		// Set the benchmark table header row
		let headers = HEADERS.map(|h| Cell::new(h).add_attribute(Attribute::Bold).fg(Color::Blue));
		table.set_header(headers);
		// Add the [C]reate results to the output
		if let Some(res) = &self.creates {
			table.add_row(res.output("[C]reate"));
		}
		// Add the [R]eads results to the output
		if let Some(res) = &self.reads {
			table.add_row(res.output("[R]ead"));
		}
		// Add the [U]pdates results to the output
		if let Some(res) = &self.updates {
			table.add_row(res.output("[U]pdate"));
		}
		// Add the [D]eletes results to the output
		if let Some(res) = &self.deletes {
			table.add_row(res.output("[D]elete"));
		}
		for scan in &self.scans {
			for run in scan.runs.iter().filter(|r| !r.indexed) {
				let label = scan_run_row_label(&scan.id, &scan.name, scan, run);
				if let Some(res) = &run.result {
					table.add_row(res.output_cells(label));
				} else {
					let mut cells = vec![label];
					cells.extend(SKIP.iter().map(|s| s.to_string()));
					table.add_row(cells);
				}
			}
			if scan.runs.iter().any(|r| r.indexed) {
				let label = format!("[I]ndex · {} · build", scan.id);
				if let Some(res) = &scan.index_build {
					table.add_row(res.output(label));
				} else {
					let mut cells = vec![label];
					cells.extend(SKIP.iter().map(|s| s.to_string()));
					table.add_row(cells);
				}
			}
			for run in scan.runs.iter().filter(|r| r.indexed) {
				let label = scan_run_row_label(&scan.id, &scan.name, scan, run);
				if let Some(res) = &run.result {
					table.add_row(res.output_cells(label));
				} else {
					let mut cells = vec![label];
					cells.extend(SKIP.iter().map(|s| s.to_string()));
					table.add_row(cells);
				}
			}
			if scan.runs.iter().any(|r| r.indexed) {
				let label = format!("[R]emoveIndex · {}", scan.id);
				if let Some(res) = &scan.index_remove {
					table.add_row(res.output(label));
				} else {
					let mut cells = vec![label];
					cells.extend(SKIP.iter().map(|s| s.to_string()));
					table.add_row(cells);
				}
			}
		}
		for (name, iterations, groups, result) in &self.batches {
			let name = format!("[B]atch::{name} ({iterations} batches of {groups})");
			if let Some(res) = &result {
				table.add_row(res.output(name));
			} else {
				let mut cells = vec![name];
				cells.extend(SKIP.iter().map(|s| s.to_string()));
				table.add_row(cells);
			}
		}
		// Right align the resource columns, found by name so a new column
		// cannot shift the alignment onto its neighbour
		for name in ["CPU", "Memory", "Reads", "Writes"] {
			let index = HEADERS.iter().position(|h| *h == name).expect("a header the table has");
			let column = table.column_mut(index).expect("a column for every header");
			column.set_cell_alignment(CellAlignment::Right);
		}
		// Output the formatted table
		write!(f, "{table}")
	}
}

impl BenchmarkResult {
	/// Writes [`CSV_HEADERS`] and one row per completed phase to `path`.
	pub(crate) fn to_csv(&self, path: &str) -> Result<(), csv::Error> {
		let mut w = Writer::from_path(path)?;
		// Write headers
		w.write_record(CSV_HEADERS)?;
		// Add the [C]reate results to the output
		if let Some(res) = &self.creates {
			w.write_record(res.output_csv("[C]reate"))?;
		}
		// Add the [R]eads results to the output
		if let Some(res) = &self.reads {
			w.write_record(res.output_csv("[R]ead"))?;
		}
		// Add the [U]pdates results to the output
		if let Some(res) = &self.updates {
			w.write_record(res.output_csv("[U]pdate"))?;
		}
		// Add the [D]eletes results to the output
		if let Some(res) = &self.deletes {
			w.write_record(res.output_csv("[D]elete"))?;
		}
		// Add the [S]cans results to the output
		for scan in &self.scans {
			for run in scan.runs.iter().filter(|r| !r.indexed) {
				let label = scan_run_row_label(&scan.id, &scan.name, scan, run);
				if let Some(res) = &run.result {
					w.write_record(res.output_csv(label))?;
				} else {
					let mut cells = vec![label];
					cells.extend(CSV_SKIP.iter().map(|s| s.to_string()));
					w.write_record(cells)?;
				}
			}
			if scan.runs.iter().any(|r| r.indexed) {
				let label = format!("[I]ndex · {} · build", scan.id);
				if let Some(res) = &scan.index_build {
					w.write_record(res.output_csv(label))?;
				} else {
					let mut cells = vec![label];
					cells.extend(CSV_SKIP.iter().map(|s| s.to_string()));
					w.write_record(cells)?;
				}
			}
			for run in scan.runs.iter().filter(|r| r.indexed) {
				let label = scan_run_row_label(&scan.id, &scan.name, scan, run);
				if let Some(res) = &run.result {
					w.write_record(res.output_csv(label))?;
				} else {
					let mut cells = vec![label];
					cells.extend(CSV_SKIP.iter().map(|s| s.to_string()));
					w.write_record(cells)?;
				}
			}
			if scan.runs.iter().any(|r| r.indexed) {
				let label = format!("[R]emoveIndex · {}", scan.id);
				if let Some(res) = &scan.index_remove {
					w.write_record(res.output_csv(label))?;
				} else {
					let mut cells = vec![label];
					cells.extend(CSV_SKIP.iter().map(|s| s.to_string()));
					w.write_record(cells)?;
				}
			}
		}
		// Add the [B]atch results to the output
		for (name, iterations, groups, result) in &self.batches {
			let name = format!("[B]atch::{name} ({iterations} batches of {groups})");
			if let Some(res) = &result {
				w.write_record(res.output_csv(name))?;
			} else {
				let mut cells = vec![name];
				cells.extend(CSV_SKIP.iter().map(|s| s.to_string()));
				w.write_record(cells)?;
			}
		}
		// Ensure all data is flushed to the file
		w.flush()?;
		Ok(())
	}

	/// Renders interactive latency charts via [`crate::chart::generate_html`].
	pub(crate) fn to_html_charts(
		&self,
		path: &str,
		database_name: &str,
	) -> Result<(), std::io::Error> {
		let html = crate::chart::generate_html(self, database_name);
		std::fs::write(path, html)
	}
}

/// Rolling samples of CPU, memory, and disk counters from [`OperationMetric`]'s background task.
struct StatsCollector {
	/// Normalised CPU usage snapshots (%).
	cpu_samples: Vec<f32>,
	/// Resident set size samples (bytes).
	memory_samples: Vec<u64>,
	/// Monotonic disk read deltas since baseline.
	disk_read_samples: Vec<u64>,
	/// Monotonic disk write deltas since baseline.
	disk_write_samples: Vec<u64>,
}

impl StatsCollector {
	/// Empty collector before the first background sample.
	fn new() -> Self {
		Self {
			cpu_samples: Vec::new(),
			memory_samples: Vec::new(),
			disk_read_samples: Vec::new(),
			disk_write_samples: Vec::new(),
		}
	}

	/// Append one polling snapshot from [`OperationMetric::background_monitor`].
	fn add_sample(&mut self, cpu: f32, memory: u64, disk_reads: u64, disk_writes: u64) {
		self.cpu_samples.push(cpu);
		self.memory_samples.push(memory);
		self.disk_read_samples.push(disk_reads);
		self.disk_write_samples.push(disk_writes);
	}

	/// Mean CPU across polled samples.
	fn cpu_average(&self) -> f32 {
		if self.cpu_samples.is_empty() {
			0.0
		} else {
			self.cpu_samples.iter().sum::<f32>() / self.cpu_samples.len() as f32
		}
	}

	/// Minimum observed CPU sample.
	fn cpu_min(&self) -> f32 {
		if self.cpu_samples.is_empty() {
			0.0
		} else {
			self.cpu_samples.iter().copied().fold(f32::INFINITY, f32::min)
		}
	}

	/// Maximum observed CPU sample.
	fn cpu_max(&self) -> f32 {
		if self.cpu_samples.is_empty() {
			0.0
		} else {
			self.cpu_samples.iter().copied().fold(f32::NEG_INFINITY, f32::max)
		}
	}

	/// Mean resident memory across polled samples.
	fn memory_average(&self) -> u64 {
		if self.memory_samples.is_empty() {
			0
		} else {
			self.memory_samples.iter().sum::<u64>() / self.memory_samples.len() as u64
		}
	}

	/// Lowest resident memory sample.
	fn memory_min(&self) -> u64 {
		self.memory_samples.iter().copied().min().unwrap_or(0)
	}

	/// Highest resident memory sample (peak RSS-style).
	fn memory_peak(&self) -> u64 {
		self.memory_samples.iter().copied().max().unwrap_or(0)
	}

	/// Last cumulative disk read delta observed by the monitor.
	fn disk_read_total(&self) -> u64 {
		self.disk_read_samples.last().copied().unwrap_or(0)
	}

	/// Last cumulative disk write delta observed by the monitor.
	fn disk_write_total(&self) -> u64 {
		self.disk_write_samples.last().copied().unwrap_or(0)
	}
}

/// CPU, memory and disk counters summed over a sampled process tree.
#[derive(Default)]
struct ProcessSample {
	/// CPU usage summed over the tree, not yet divided by the number of CPUs (%).
	cpu: f32,
	/// Resident memory of the process, or of the tree with shared pages counted
	/// once (bytes).
	memory: u64,
	/// Cumulative disk counters summed over the tree.
	disk: DiskUsage,
}

impl ProcessSample {
	fn add(&mut self, process: &Process) {
		let disk = process.disk_usage();
		self.cpu += process.cpu_usage();
		self.memory += process.memory();
		self.disk.total_read_bytes += disk.total_read_bytes;
		self.disk.total_written_bytes += disk.total_written_bytes;
	}
}

/// Refreshes `system` and sums the counters of `pid` and, when `tree` is set,
/// every process descended from it.
///
/// A server is not always one process: Postgres serves each connection from a
/// child of the postmaster, so sampling the postmaster alone would miss most
/// of its CPU and memory. The client is sampled on its own, since its children
/// (none, in practice) are not the database.
///
/// Memory is the resident set size of a single process. For a tree of several
/// processes, summing RSS counts every shared page once per process that maps
/// it, so the tree's memory comes from [`resources::tree_memory`] instead.
///
/// Returns [`None`] once `pid` has exited.
fn sample_process(
	system: &mut System,
	pid: Pid,
	tree: bool,
	refresh_kind: ProcessRefreshKind,
) -> Option<ProcessSample> {
	let targets = if tree {
		ProcessesToUpdate::All
	} else {
		ProcessesToUpdate::Some(&[pid])
	};
	system.refresh_processes_specifics(targets, true, refresh_kind);
	let mut sample = ProcessSample::default();
	sample.add(system.process(pid)?);
	if tree {
		let mut members = vec![pid.as_u32()];
		let mut parents = vec![pid];
		while let Some(parent) = parents.pop() {
			for (child, process) in system.processes() {
				if process.parent() == Some(parent) && process.thread_kind().is_none() {
					sample.add(process);
					members.push(child.as_u32());
					parents.push(*child);
				}
			}
		}
		if members.len() > 1
			&& let Some(memory) = resources::tree_memory(&members)
		{
			sample.memory = memory;
		}
	}
	Some(sample)
}

/// Live [`sysinfo`] handle plus background polling used to build an [`OperationResult`].
pub(super) struct OperationMetric {
	/// Shared system state for synchronous refresh calls.
	system: System,
	/// Process under test (benchmark worker or explicit `--pid`).
	pid: Pid,
	/// Whether the descendants of `pid` are sampled along with it.
	tree: bool,
	/// Wall-clock start for elapsed time.
	start_time: Instant,
	/// Disk counters before the phase (subtracted for delta I/O).
	initial_disk_usage: DiskUsage,
	/// Which process fields to refresh each poll.
	refresh_kind: ProcessRefreshKind,
	/// Samples filled by [`StatsCollector`].
	stats_collector: Arc<Mutex<StatsCollector>>,
	/// Tokio task driving [`OperationMetric::background_monitor`].
	monitor_handle: Option<JoinHandle<()>>,
}

impl OperationMetric {
	/// Starts periodic polling for the given PID (defaults to current process).
	///
	/// Another process is sampled together with its descendants; the current
	/// process is sampled on its own.
	pub(super) fn new(pid: Option<u32>) -> Self {
		// We collect the PID
		let own = process::id();
		let pid = pid.unwrap_or(own);
		let tree = pid != own;
		let pid = Pid::from(pid as usize);
		// Threads are not processes of their own here: their usage is already
		// counted in the process they belong to.
		let refresh_kind = ProcessRefreshKind::nothing()
			.with_memory()
			.with_cpu()
			.with_disk_usage()
			.without_tasks();
		let system =
			System::new_with_specifics(RefreshKind::nothing().with_processes(refresh_kind));

		// Create stats collector
		let stats_collector = Arc::new(Mutex::new(StatsCollector::new()));

		let mut metric = Self {
			pid,
			tree,
			system,
			start_time: Instant::now(),
			initial_disk_usage: DiskUsage::default(),
			refresh_kind,
			stats_collector: stats_collector.clone(),
			monitor_handle: None,
		};

		// We collect the disk usage before the test, so we can subtract it from the count after test
		if let Some(sample) = metric.collect_process() {
			metric.initial_disk_usage = sample.disk;
		}
		metric.start_time = Instant::now();

		// Spawn background monitoring task
		let monitor_handle = tokio::spawn(Self::background_monitor(
			pid,
			tree,
			refresh_kind,
			metric.initial_disk_usage,
			stats_collector,
		));
		metric.monitor_handle = Some(monitor_handle);

		metric
	}

	/// Refreshes and returns the watched process's counters, if it is still alive.
	fn collect_process(&mut self) -> Option<ProcessSample> {
		sample_process(&mut self.system, self.pid, self.tree, self.refresh_kind)
	}

	/// Polls CPU/memory/disk for `pid` on a fixed interval until the process exits.
	async fn background_monitor(
		pid: Pid,
		tree: bool,
		refresh_kind: ProcessRefreshKind,
		initial_disk_usage: DiskUsage,
		stats_collector: Arc<Mutex<StatsCollector>>,
	) {
		let mut system =
			System::new_with_specifics(RefreshKind::nothing().with_processes(refresh_kind));
		let mut interval = tokio::time::interval(Duration::from_millis(250));

		loop {
			interval.tick().await;

			// Refresh process stats
			if let Some(sample) = sample_process(&mut system, pid, tree, refresh_kind) {
				let cpu = sample.cpu / num_cpus::get() as f32;
				let memory = sample.memory;
				let disk_usage = sample.disk;

				// Calculate disk I/O relative to initial values
				let disk_reads =
					disk_usage.total_read_bytes.saturating_sub(initial_disk_usage.total_read_bytes);
				let disk_writes = disk_usage
					.total_written_bytes
					.saturating_sub(initial_disk_usage.total_written_bytes);

				// Add sample to collector
				if let Ok(mut collector) = stats_collector.lock() {
					collector.add_sample(cpu, memory, disk_reads, disk_writes);
				}
			} else {
				// Process no longer exists, stop monitoring
				break;
			}
		}
	}
}

/// How many of a vector scan's queries the engine accepted and then failed to
/// answer.
///
/// Latency and recall are both taken over the queries that succeeded, so this
/// is the third number needed to read them: an index that answers 90% of its
/// queries at high recall has not scored that recall on the other 10%.
#[derive(Clone, Copy, Debug, PartialEq, Serialize)]
pub(crate) struct QueryFailures {
	/// Queries that failed.
	pub(crate) failed: u32,
	/// Queries attempted: those that failed plus those that succeeded.
	pub(crate) attempted: u32,
	/// `failed / attempted`, or 0 for a leg that attempted nothing.
	pub(crate) rate: f64,
}

impl QueryFailures {
	/// Figures for a leg in which `failed` queries failed and `succeeded`
	/// queries were answered.
	pub(crate) fn new(failed: u32, succeeded: u64) -> Self {
		let attempted = (succeeded as u32).saturating_add(failed);
		let rate = if attempted == 0 {
			0.0
		} else {
			failed as f64 / attempted as f64
		};
		Self {
			failed,
			attempted,
			rate,
		}
	}

	/// Whether every query attempted failed, leaving no latency to report.
	fn all_failed(&self) -> bool {
		self.attempted > 0 && self.failed == self.attempted
	}

	/// The rate as a percentage. Two decimals, so one failure in ten thousand
	/// still reads as non-zero.
	pub(crate) fn rate_display(&self) -> String {
		format!("{:.2}%", self.rate * 100.0)
	}
}

#[derive(Serialize)]
/// Histogram-backed latency stats plus resource usage for one benchmark phase.
pub(crate) struct OperationResult {
	// The latency figures below are `None`, serialised as `null`, for a vector
	// scan whose every query failed: no latency was recorded, and the empty
	// histogram's zeros would read as the fastest leg in any consumer of the
	// JSON. Read them through the accessors and check `has_latency`.
	/// Mean latency (microseconds, HDR histogram centroids).
	mean: Option<f64>,
	/// Minimum observed latency (µs).
	min: Option<u64>,
	/// Maximum observed latency (µs).
	max: Option<u64>,
	/// 99th percentile latency (µs).
	q99: Option<u64>,
	/// 95th percentile latency (µs).
	q95: Option<u64>,
	/// 75th percentile latency (µs).
	q75: Option<u64>,
	/// Median latency (µs).
	q50: Option<u64>,
	/// 25th percentile latency (µs).
	q25: Option<u64>,
	/// 1st percentile latency (µs).
	q01: Option<u64>,
	/// Inter-quartile range (`q75 - q25`).
	iqr: Option<u64>,
	/// Throughput: `samples / elapsed_seconds`. For a vector scan with failed
	/// queries, that is answered queries per second.
	ops: f64,
	/// Wall-clock duration of the whole phase.
	elapsed: Duration,
	/// Number of logical iterations aggregated into `histogram`.
	samples: u32,
	/// Recall@k for a vector scan, scored against harness-computed ground
	/// truth. `None` for every non-vector operation, and for a vector scan run
	/// without a corpus seed (no reproducible corpus, so no answer key).
	#[serde(skip_serializing_if = "Option::is_none")]
	pub(crate) recall: Option<RecallSummary>,
	/// Queries a vector scan's engine accepted and failed to answer. `None`
	/// for every non-vector operation; a vector scan always sets it, and a
	/// zero there means none failed.
	#[serde(skip_serializing_if = "Option::is_none")]
	pub(crate) query_failures: Option<QueryFailures>,
	/// Share of the corpus this leg's KNN filter admitted, measured while the
	/// answer key was computed. `None` for every unfiltered leg.
	///
	/// Reported beside recall because the two are only meaningful together: an
	/// engine that post-filters answers a 1%-selective query with a handful of
	/// rows very quickly, and the latency alone reads as a win. Selectivity is
	/// what turns that into a recall collapse anyone can see.
	#[serde(skip_serializing_if = "Option::is_none")]
	pub(crate) filter_selectivity: Option<f64>,
	/// For an index build: when the engine's build call returned, measured from
	/// the start of the build. `None` for every other operation.
	///
	/// A build row is timed until the index serves at index speed, because that
	/// is the only definition under which a synchronous engine and one that
	/// finishes in the background can share a column. This keeps the other half:
	/// for pgvector it equals the full build, while for a 1M-row SurrealDB HNSW
	/// index it was under a minute of a build that ran on for over an hour. It is
	/// diagnostic, not comparable — the summary table deliberately does not show
	/// it, so the column readers compare is the one that means the same thing
	/// everywhere.
	#[serde(skip_serializing_if = "Option::is_none")]
	build_returned: Option<Duration>,
	/// Snapshot CPU at end of phase (normalised by core count).
	cpu_usage: f32,
	/// Min / max / avg from polled samples when available.
	cpu_min: f32,
	cpu_max: f32,
	cpu_avg: f32,
	/// Resident memory at final sysinfo snapshot (bytes).
	used_memory: u64,
	/// Lowest RSS sample from background polling (bytes).
	memory_min: u64,
	/// Peak RSS from polling (bytes).
	memory_max: u64,
	/// Mean RSS across polls (bytes).
	memory_avg: u64,
	/// Delta disk bytes read/written attributed to the process.
	disk_usage: DiskUsage,
	/// Host load averages at end of phase.
	load_avg: LoadAvg,
}

impl OperationResult {
	/// Samples recorded in this phase's histogram.
	pub(crate) fn samples(&self) -> u32 {
		self.samples
	}

	/// Recall cell for the summary table: mean and 5th percentile, or `-` for
	/// anything that is not a scored vector scan.
	///
	/// Both figures are shown because the mean alone hides the shape — an index
	/// can average well and still answer a tail of queries badly, which is the
	/// characteristic failure of a graph index on data it indexed poorly.
	fn recall_display(&self) -> String {
		match self.recall {
			Some(r) => format!("{:.3} / {:.2}", r.mean, r.p5),
			None => "-".to_string(),
		}
	}

	/// Attach recall figures scored for a vector scan.
	pub(crate) fn with_recall(mut self, recall: Option<RecallSummary>) -> Self {
		self.recall = recall;
		self
	}

	/// Attach the failed-query count of a vector scan.
	pub(crate) fn with_query_failures(mut self, failures: Option<QueryFailures>) -> Self {
		self.query_failures = failures;
		if failures.is_some_and(|f| f.all_failed()) {
			self.mean = None;
			self.min = None;
			self.max = None;
			self.q99 = None;
			self.q95 = None;
			self.q75 = None;
			self.q50 = None;
			self.q25 = None;
			self.q01 = None;
			self.iqr = None;
		}
		self
	}

	/// The failed-query count, if this is a vector scan.
	pub(crate) fn query_failures(&self) -> Option<QueryFailures> {
		self.query_failures
	}

	/// Failure cell for the summary table: the rate with the counts behind it,
	/// or `-` for anything that is not a vector scan.
	///
	/// A leg that fails some queries still has a latency and a recall, so it
	/// renders as a full row with this cell set. That is what tells it apart
	/// from a skipped leg, which is `-` throughout.
	fn failure_display(&self) -> String {
		match self.query_failures {
			Some(f) if f.failed > 0 => {
				format!("{} ({}/{})", f.rate_display(), f.failed, f.attempted)
			}
			Some(f) => f.rate_display(),
			None => "-".to_string(),
		}
	}

	/// Whether the latency figures describe anything. A vector scan whose
	/// every query failed recorded no latency, and its zeros would read as an
	/// impossibly fast leg.
	pub(crate) fn has_latency(&self) -> bool {
		self.mean.is_some()
	}

	/// A latency cell in milliseconds, or `-` where no latency was recorded.
	fn ms(micros: Option<f64>) -> String {
		match micros {
			Some(v) => format!("{:.2} ms", v / 1000.0),
			None => "-".to_string(),
		}
	}

	/// [`Self::output`] as table cells, with the failure cell in red when any
	/// query failed so a partly failing leg stands out from a clean one.
	pub(crate) fn output_cells<S>(&self, name: S) -> Vec<Cell>
	where
		S: ToString,
	{
		let failed = self.query_failures.is_some_and(|f| f.failed > 0);
		let column = HEADERS.iter().position(|h| *h == "Failed");
		self.output(name)
			.into_iter()
			.enumerate()
			.map(|(i, text)| {
				let cell = Cell::new(text);
				if failed && Some(i) == column {
					cell.fg(Color::Red).add_attribute(Attribute::Bold)
				} else {
					cell
				}
			})
			.collect()
	}

	/// Attach the measured selectivity of a filtered vector leg.
	pub(crate) fn with_filter_selectivity(mut self, selectivity: Option<f64>) -> Self {
		self.filter_selectivity = selectivity;
		self
	}

	/// Attach when an index build's own call returned.
	pub(crate) fn with_build_returned(mut self, returned: Option<Duration>) -> Self {
		self.build_returned = returned;
		self
	}

	/// When an index build's own call returned, if this is a build.
	pub(crate) fn build_returned(&self) -> Option<Duration> {
		self.build_returned
	}

	/// The slowest sample. For a single-sample phase such as an index build,
	/// that is the operation's own duration — measured on the same clock as
	/// [`Self::build_returned`], which the phase's wall-clock total is not: that
	/// also counts spawning the workers and stopping the resource monitor.
	pub(crate) fn slowest(&self) -> Duration {
		Duration::from_micros(self.max())
	}

	/// Selectivity cell for the summary table, or `-` for an unfiltered leg.
	fn selectivity_display(&self) -> String {
		match self.filter_selectivity {
			Some(s) => crate::benchmark::format_selectivity(s),
			None => "-".to_string(),
		}
	}

	/// Finalises histogram + [`OperationMetric`] snapshots into serialisable stats.
	pub(crate) fn new(mut metric: OperationMetric, histogram: Histogram<u64>) -> Self {
		let elapsed = metric.start_time.elapsed();

		// Stop the background monitor and wait for it to complete
		if let Some(handle) = metric.monitor_handle.take() {
			handle.abort();
		}

		// Collect final stats from the background monitor
		let (
			cpu_min,
			cpu_max,
			cpu_avg,
			memory_min,
			memory_max,
			memory_avg,
			final_disk_reads,
			final_disk_writes,
		) = if let Ok(collector) = metric.stats_collector.lock() {
			(
				collector.cpu_min(),
				collector.cpu_max(),
				collector.cpu_average(),
				collector.memory_min(),
				collector.memory_peak(),
				collector.memory_average(),
				collector.disk_read_total(),
				collector.disk_write_total(),
			)
		} else {
			(0.0, 0.0, 0.0, 0, 0, 0, 0, 0)
		};

		// Get final process stats
		let (mut cpu_usage, used_memory, mut disk_usage) =
			if let Some(sample) = metric.collect_process() {
				(sample.cpu, sample.memory, sample.disk)
			} else {
				(0.0, 0, DiskUsage::default())
			};

		// Subtract the initial disk usage
		disk_usage.total_written_bytes = disk_usage
			.total_written_bytes
			.saturating_sub(metric.initial_disk_usage.total_written_bytes);
		disk_usage.total_read_bytes =
			disk_usage.total_read_bytes.saturating_sub(metric.initial_disk_usage.total_read_bytes);

		// Use monitored disk I/O if available and greater than final snapshot
		if final_disk_writes > 0 {
			disk_usage.total_written_bytes = disk_usage.total_written_bytes.max(final_disk_writes);
		}
		if final_disk_reads > 0 {
			disk_usage.total_read_bytes = disk_usage.total_read_bytes.max(final_disk_reads);
		}

		// Divide the cpu usage by the number of cpus to get a normalized valued
		cpu_usage /= num_cpus::get() as f32;

		// Metrics
		let q75 = histogram.value_at_quantile(0.75);
		let q25 = histogram.value_at_quantile(0.25);
		// Counted from the histogram: a timed run's sample count is only known
		// once it has finished.
		let samples = histogram.len() as u32;
		let ops = samples as f64 / (elapsed.as_nanos() as f64 / 1_000_000_000.0);

		Self {
			samples,
			// Set by `with_recall` for vector scans only.
			recall: None,
			// Set by `with_query_failures` for vector scans only.
			query_failures: None,
			// Set by `with_filter_selectivity` for filtered vector legs only.
			filter_selectivity: None,
			// Set by `with_build_returned` for index builds only.
			build_returned: None,
			mean: Some(histogram.mean()),
			min: Some(histogram.min()),
			max: Some(histogram.max()),
			q99: Some(histogram.value_at_quantile(0.99)),
			q95: Some(histogram.value_at_quantile(0.95)),
			q75: Some(q75),
			q50: Some(histogram.value_at_quantile(0.50)),
			q25: Some(q25),
			q01: Some(histogram.value_at_quantile(0.01)),
			iqr: Some(q75 - q25),
			ops,
			elapsed,
			cpu_usage,
			cpu_min,
			cpu_max,
			cpu_avg,
			used_memory,
			memory_min,
			memory_max,
			memory_avg,
			disk_usage,
			load_avg: System::load_average(),
		}
	}
	/// Wall-clock duration of the whole phase.
	#[cfg(test)]
	pub(crate) fn elapsed(&self) -> Duration {
		self.elapsed
	}

	/// Output the total time for this operation
	pub(crate) fn total_time(&self) -> String {
		format_duration(self.elapsed)
	}
	/// Output this operation as a table row
	pub(crate) fn output<S>(&self, name: S) -> Vec<String>
	where
		S: ToString,
	{
		// Format CPU as "avg% (min%-max%)" or just "avg%" if no samples
		let cpu_display = if self.cpu_avg > 0.0 || self.cpu_min > 0.0 || self.cpu_max > 0.0 {
			format!("{:.2}% ({:.2}%-{:.2}%)", self.cpu_avg, self.cpu_min, self.cpu_max)
		} else {
			format!("{:.2}%", self.cpu_usage)
		};
		// Format Memory as "peak" only (without average)
		let memory_display = if self.memory_max > 0 {
			format!("{}", ByteSize(self.memory_max))
		} else {
			format!("{}", ByteSize(self.used_memory))
		};
		// Output the result as a table row
		vec![
			name.to_string(),
			format_duration(self.elapsed),
			Self::ms(self.mean),
			Self::ms(self.max.map(|v| v as f64)),
			Self::ms(self.q99.map(|v| v as f64)),
			Self::ms(self.q95.map(|v| v as f64)),
			Self::ms(self.min.map(|v| v as f64)),
			self.recall_display(),
			self.failure_display(),
			self.selectivity_display(),
			format!("{:.2}", self.ops),
			cpu_display,
			memory_display,
			format!("{}", ByteSize(self.disk_usage.total_read_bytes)),
			format!("{}", ByteSize(self.disk_usage.total_written_bytes)),
		]
	}

	/// Output this operation as a CSV row with separate columns for stats
	pub(crate) fn output_csv<S>(&self, name: S) -> Vec<String>
	where
		S: ToString,
	{
		// Use monitored stats if available, otherwise fall back to final snapshot
		let cpu_avg = if self.cpu_avg > 0.0 {
			self.cpu_avg
		} else {
			self.cpu_usage
		};
		let cpu_min = if self.cpu_min > 0.0 {
			self.cpu_min
		} else {
			self.cpu_usage
		};
		let cpu_max = if self.cpu_max > 0.0 {
			self.cpu_max
		} else {
			self.cpu_usage
		};
		let memory_peak = if self.memory_max > 0 {
			self.memory_max
		} else {
			self.used_memory
		};
		let memory_avg = if self.memory_avg > 0 {
			self.memory_avg
		} else {
			self.used_memory
		};

		vec![
			name.to_string(),
			format_duration(self.elapsed),
			Self::ms(self.mean),
			Self::ms(self.max.map(|v| v as f64)),
			Self::ms(self.q99.map(|v| v as f64)),
			Self::ms(self.q95.map(|v| v as f64)),
			Self::ms(self.q75.map(|v| v as f64)),
			Self::ms(self.q50.map(|v| v as f64)),
			Self::ms(self.q25.map(|v| v as f64)),
			Self::ms(self.q01.map(|v| v as f64)),
			Self::ms(self.min.map(|v| v as f64)),
			Self::ms(self.iqr.map(|v| v as f64)),
			self.recall.map_or_else(|| "-".to_string(), |r| format!("{:.4}", r.mean)),
			self.recall.map_or_else(|| "-".to_string(), |r| format!("{:.4}", r.p5)),
			self.recall.map_or_else(|| "-".to_string(), |r| format!("{:.4}", r.min)),
			self.query_failures.map_or_else(|| "-".to_string(), |f| f.failed.to_string()),
			self.query_failures.map_or_else(|| "-".to_string(), |f| format!("{:.6}", f.rate)),
			self.filter_selectivity.map_or_else(|| "-".to_string(), |s| format!("{s:.6}")),
			format!("{:.2}", self.ops),
			format!("{:.2}", cpu_avg),
			format!("{:.2}", cpu_min),
			format!("{:.2}", cpu_max),
			format!("{}", memory_peak),
			format!("{}", memory_avg),
			format!("{}", self.disk_usage.total_read_bytes),
			format!("{}", self.disk_usage.total_written_bytes),
			format!("{:.2}", self.load_avg.one),
			format!(
				"{:.2}/{:.2}/{:.2}",
				self.load_avg.one, self.load_avg.five, self.load_avg.fifteen
			),
			self.build_returned.map_or_else(|| "-".to_string(), format_duration),
		]
	}

	/// Get the operations per second
	pub(crate) fn ops(&self) -> f64 {
		self.ops
	}

	/// Samples attempted: those recorded plus, for a vector scan, the queries
	/// that failed.
	pub(crate) fn attempted(&self) -> u32 {
		self.query_failures.map_or(self.samples, |f| f.attempted)
	}

	/// Samples attempted per second. Equal to [`Self::ops`] unless queries
	/// failed; this is what sizes a measured window, because a window claims a
	/// sample for every query it starts, answered or not.
	pub(crate) fn attempted_ops(&self) -> f64 {
		let secs = self.elapsed.as_secs_f64();
		if secs > 0.0 {
			self.attempted() as f64 / secs
		} else {
			self.ops
		}
	}

	// The latency accessors read 0 for a leg with no latency recorded, so a
	// caller that draws or compares latency checks `has_latency` first.

	/// Get the mean duration
	pub(crate) fn mean(&self) -> f64 {
		self.mean.unwrap_or(0.0)
	}

	/// Get the minimum duration
	pub(crate) fn min(&self) -> u64 {
		self.min.unwrap_or(0)
	}

	/// Get the maximum duration
	pub(crate) fn max(&self) -> u64 {
		self.max.unwrap_or(0)
	}

	/// Get the 99th percentile duration
	pub(crate) fn q99(&self) -> u64 {
		self.q99.unwrap_or(0)
	}

	/// Get the 95th percentile duration
	pub(crate) fn q95(&self) -> u64 {
		self.q95.unwrap_or(0)
	}

	/// Get the 75th percentile duration
	pub(crate) fn q75(&self) -> u64 {
		self.q75.unwrap_or(0)
	}

	/// Get the 50th percentile duration
	pub(crate) fn q50(&self) -> u64 {
		self.q50.unwrap_or(0)
	}

	/// Get the 25th percentile duration
	pub(crate) fn q25(&self) -> u64 {
		self.q25.unwrap_or(0)
	}

	/// Get the 1st percentile duration
	pub(crate) fn q01(&self) -> u64 {
		self.q01.unwrap_or(0)
	}

	/// Get the CPU usage
	pub(crate) fn cpu_usage(&self) -> f32 {
		self.cpu_usage
	}

	/// Get the used memory
	pub(crate) fn used_memory(&self) -> u64 {
		self.used_memory
	}

	/// Get the disk usage
	pub(crate) fn disk_usage(&self) -> &DiskUsage {
		&self.disk_usage
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn process_tree_includes_children() {
		let mut child = std::process::Command::new("sleep").arg("30").spawn().unwrap();
		let child_pid = Pid::from(child.id() as usize);
		let pid = Pid::from(process::id() as usize);
		let refresh_kind = ProcessRefreshKind::nothing().with_memory().without_tasks();
		let mut system = System::new();
		let alone = sample_process(&mut system, pid, false, refresh_kind).unwrap();
		let tree = sample_process(&mut system, pid, true, refresh_kind).unwrap();
		let sleep = system.process(child_pid).unwrap().memory();
		child.kill().unwrap();
		child.wait().unwrap();
		assert!(sleep > 0);
		// Our own memory moves between the two samples (other tests run
		// concurrently), so only assert the tree covers the child itself
		assert!(tree.memory >= sleep);
		assert!(tree.memory > 0 && alone.memory > 0);
		// A process that has exited is reported as gone
		assert!(sample_process(&mut system, child_pid, false, refresh_kind).is_none());
	}

	/// A vector scan result with `failed` of `failed + answered` queries failed,
	/// each answered one taking 2ms.
	fn vector_result(failed: u32, answered: u32) -> OperationResult {
		let mut histogram = Histogram::<u64>::new(3).unwrap();
		for _ in 0..answered {
			histogram.record(2_000).unwrap();
		}
		let succeeded = histogram.len();
		OperationResult::new(OperationMetric::new(None), histogram)
			.with_query_failures(Some(QueryFailures::new(failed, succeeded)))
	}

	#[test]
	fn failure_rate_is_failed_over_attempted() {
		let f = QueryFailures::new(98, 902);
		assert_eq!((f.failed, f.attempted), (98, 1000));
		assert!((f.rate - 0.098).abs() < 1e-12);
		assert_eq!(f.rate_display(), "9.80%");
		let none = QueryFailures::new(0, 1000);
		assert_eq!(none.rate, 0.0);
		assert!(!none.all_failed());
		let all = QueryFailures::new(7, 0);
		assert_eq!(all.rate, 1.0);
		assert!(all.all_failed());
		// Nothing attempted is not "everything failed".
		let empty = QueryFailures::new(0, 0);
		assert_eq!(empty.rate, 0.0);
		assert!(!empty.all_failed());
		// One in ten thousand still reads as non-zero.
		assert_eq!(QueryFailures::new(1, 9_999).rate_display(), "0.01%");
	}

	/// Every row matches its header, so a new column cannot shift the others.
	#[tokio::test]
	async fn rows_match_their_headers() {
		let res = vector_result(1, 3);
		assert_eq!(res.output("x").len(), HEADERS.len());
		assert_eq!(res.output_cells("x").len(), HEADERS.len());
		assert_eq!(res.output_csv("x").len(), CSV_HEADERS.len());
		assert_eq!(SKIP.len() + 1, HEADERS.len());
		assert_eq!(CSV_SKIP.len() + 1, CSV_HEADERS.len());
	}

	fn cell(row: &[String], headers: &[&str], name: &str) -> String {
		row[headers.iter().position(|h| *h == name).unwrap()].clone()
	}

	/// A partly failing leg is a full row with the failure cell set, which is
	/// what tells it apart from a skip (`-` throughout); a clean leg reports a
	/// zero; anything else reports nothing.
	#[tokio::test]
	async fn the_failure_cell_tells_a_failing_leg_from_a_clean_one_and_a_skip() {
		let failing = vector_result(25, 75).output("x");
		assert_eq!(cell(&failing, &HEADERS, "Failed"), "25.00% (25/100)");
		assert_eq!(cell(&failing, &HEADERS, "Mean"), "2.00 ms");
		assert_ne!(failing[1..], SKIP.map(String::from)[..]);
		let clean = vector_result(0, 10).output("x");
		assert_eq!(cell(&clean, &HEADERS, "Failed"), "0.00%");
		let other = OperationResult::new(OperationMetric::new(None), Histogram::new(3).unwrap());
		assert_eq!(cell(&other.output("x"), &HEADERS, "Failed"), "-");
		let csv = vector_result(25, 75).output_csv("x");
		assert_eq!(cell(&csv, &CSV_HEADERS, "Failed_queries"), "25");
		assert_eq!(cell(&csv, &CSV_HEADERS, "Failure_rate"), "0.250000");
		let csv = other.output_csv("x");
		assert_eq!(cell(&csv, &CSV_HEADERS, "Failed_queries"), "-");
		assert_eq!(cell(&csv, &CSV_HEADERS, "Failure_rate"), "-");
	}

	/// The failure cell is red when any query failed, and plain otherwise.
	#[tokio::test]
	async fn a_failing_leg_is_coloured() {
		let at = HEADERS.iter().position(|h| *h == "Failed").unwrap();
		let failing = vector_result(1, 9).output_cells("x");
		let clean = vector_result(0, 10).output_cells("x");
		assert_eq!(
			failing[at].clone(),
			Cell::new("10.00% (1/10)").fg(Color::Red).add_attribute(Attribute::Bold)
		);
		assert_eq!(clean[at].clone(), Cell::new("0.00%"));
	}

	/// A leg whose every query failed has no latency: its cells are `-`, not
	/// zeros that would read as the fastest leg in the table.
	#[tokio::test]
	async fn a_leg_whose_every_query_failed_shows_no_latency() {
		let row = vector_result(10, 0).output("x");
		for name in ["Mean", "Max", "99th", "95th", "Min"] {
			assert_eq!(cell(&row, &HEADERS, name), "-", "{name}");
		}
		assert_eq!(cell(&row, &HEADERS, "Failed"), "100.00% (10/10)");
		let csv = vector_result(10, 0).output_csv("x");
		assert_eq!(cell(&csv, &CSV_HEADERS, "Mean"), "-");
		assert_eq!(cell(&csv, &CSV_HEADERS, "IQR"), "-");
	}

	/// The JSON carries the counts and the rate for a vector scan, and omits
	/// the field for anything else.
	#[tokio::test]
	async fn failures_are_serialised_for_vector_scans_only() {
		let json = serde_json::to_value(vector_result(3, 7)).unwrap();
		assert_eq!(json["query_failures"]["failed"], 3);
		assert_eq!(json["query_failures"]["attempted"], 10);
		assert!((json["query_failures"]["rate"].as_f64().unwrap() - 0.3).abs() < 1e-12);
		let other = OperationResult::new(OperationMetric::new(None), Histogram::new(3).unwrap());
		assert!(serde_json::to_value(other).unwrap().get("query_failures").is_none());
	}

	/// A timed window is sized on attempts, because it claims a sample for every
	/// query it starts: sized on answers, a leg failing half its queries would
	/// close its window early.
	#[tokio::test]
	async fn attempts_count_failed_queries_and_answers_do_not() {
		let res = vector_result(30, 10);
		assert_eq!((res.samples(), res.attempted()), (10, 40));
		assert!((res.attempted_ops() / res.ops() - 4.0).abs() < 1e-9);
		let clean = vector_result(0, 10);
		assert_eq!(clean.attempted(), 10);
		assert!((clean.attempted_ops() - clean.ops()).abs() < 1e-9);
		// Every query failed: no answers, but attempts to size a window on.
		let all = vector_result(10, 0);
		assert_eq!(all.ops(), 0.0);
		assert!(all.attempted_ops() > 0.0);
		assert!(!all.has_latency());
	}

	/// A leg whose every query failed writes its latency as null in the JSON,
	/// not the empty histogram's zeros, which a consumer would read as 0 µs.
	#[tokio::test]
	async fn a_leg_with_no_latency_serialises_it_as_null() {
		let json = serde_json::to_value(vector_result(10, 0)).unwrap();
		for name in ["mean", "min", "max", "q99", "q95", "q75", "q50", "q25", "q01", "iqr"] {
			assert!(json[name].is_null(), "{name} = {}", json[name]);
		}
		assert_eq!(json["ops"], 0.0, "throughput is a real zero");
		let json = serde_json::to_value(vector_result(1, 9)).unwrap();
		assert!(json["mean"].as_f64().is_some_and(|v| v >= 2000.0), "{}", json["mean"]);
		assert!(json["q99"].as_u64().is_some_and(|v| v >= 2000), "{}", json["q99"]);
	}
}
