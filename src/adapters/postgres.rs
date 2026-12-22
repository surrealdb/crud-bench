#![cfg(feature = "postgres")]

use crate::benchmark::NOT_SUPPORTED_ERROR;
use crate::dialect::{AnsiSqlDialect, Dialect, PostgresDialect};
use crate::docker::DockerParams;
use crate::engine::{BenchmarkClient, BenchmarkEngine, KnnKey, ScanContext};
use crate::memory::Config;
use crate::util::sql::{PgPoint, bench_to_postgres_param};
use crate::value::BenchValue;
use crate::valueprovider::{ColumnType, Columns};
use crate::vectorfilter::{FilterColumnType, ListSyntax};
use crate::{
	Benchmark, Index, KeyType, Projection, Scan, VectorDistance, VectorIndexStrategy,
	VectorQuerySpec,
};
use anyhow::{Result, anyhow, bail};
use chrono::{NaiveDateTime, TimeZone, Utc};
use rust_decimal::Decimal;
use std::hint::black_box;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio_postgres::types::{Json, ToSql};
use tokio_postgres::{Client, NoTls, Row};

pub const DEFAULT: &str = "host=127.0.0.1 user=postgres password=postgres";

/// pgvector operator-class for a given [`VectorDistance`].
fn pgvector_ops_for(d: VectorDistance) -> &'static str {
	match d {
		VectorDistance::Cosine => "vector_cosine_ops",
		VectorDistance::Euclidean => "vector_l2_ops",
		VectorDistance::InnerProduct => "vector_ip_ops",
		VectorDistance::Manhattan => "vector_l1_ops",
	}
}

/// Build the KNN statement for a resolved vector query.
///
/// Pure, so the statement can be asserted without a server — see the note on
/// SurrealDB's equivalent for why the filtered forms in particular need that.
///
/// The predicate is inlined rather than bound, so the query vector keeps `$1`
/// whatever the filter looks like. Safe to inline because
/// `VectorFilter::validate` restricts literals to a charset that needs no
/// escaping; see the charset rationale in `vectorfilter`.
///
/// Which plan this produces is pgvector's choice and the thing being measured:
/// it may pre-filter with a sequential scan, or search the HNSW index and
/// discard the non-matching hits. The second is fast and returns fewer than k
/// rows on a narrow predicate, which is exactly the collapse recall is here to
/// expose.
fn pgvector_knn_sql(vq: &VectorQuerySpec) -> String {
	let op = pgvector_op_for(vq.distance);
	let field = AnsiSqlDialect::escape_field(vq.field.clone());
	let k = vq.top_k;
	let where_clause = vq
		.filter()
		.map(|f| format!("WHERE {} ", f.to_sql::<AnsiSqlDialect>(ListSyntax::Parens)))
		.unwrap_or_default();
	format!("SELECT id FROM record {where_clause}ORDER BY {field} {op} $1 LIMIT {k}")
}

/// pgvector distance operator used in `ORDER BY` for a given [`VectorDistance`].
fn pgvector_op_for(d: VectorDistance) -> &'static str {
	match d {
		VectorDistance::Cosine => "<=>",
		VectorDistance::Euclidean => "<->",
		VectorDistance::InnerProduct => "<#>",
		VectorDistance::Manhattan => "<+>",
	}
}

/// The session statements that put pgvector's iterative-scan settings where
/// a resolved HNSW leg needs them.
///
/// An `iterative_scan` leg sets the mode and either sets `hnsw.max_scan_tuples`
/// or resets it to pgvector's default, so a bound from an earlier scan never
/// leaks into one that did not ask for it. A default leg resets iterative
/// scans to the server's default only when `was_set` says this session had
/// them on: a session that never did is already at the default, and leaving
/// it alone keeps a default run working on a pgvector without the GUC.
///
/// It resets rather than sets `off`, because the default moved: pgvector 0.8
/// starts with iterative scans off, and 1.0 with `strict_order`. Setting `off`
/// would run a default leg on 1.0 differently after an iterative scan than
/// before one, under the same label.
fn iterative_scan_sql(vq: &VectorQuerySpec, was_set: bool) -> Vec<String> {
	match &vq.iterative_scan {
		Some(iterative) => vec![
			format!("SET hnsw.iterative_scan = {}", iterative.mode.as_str()),
			match iterative.max_scan_tuples {
				Some(n) => format!("SET hnsw.max_scan_tuples = {n}"),
				None => "RESET hnsw.max_scan_tuples".to_string(),
			},
			match iterative.scan_mem_multiplier {
				Some(m) => format!("SET hnsw.scan_mem_multiplier = {m}"),
				None => "RESET hnsw.scan_mem_multiplier".to_string(),
			},
		],
		None if was_set => vec![
			"RESET hnsw.iterative_scan".to_string(),
			"RESET hnsw.max_scan_tuples".to_string(),
			"RESET hnsw.scan_mem_multiplier".to_string(),
		],
		None => Vec::new(),
	}
}

/// Whether a server with `extensions`, and pgvector at `pgvector_version`
/// (`pg_extension.extversion`, `None` when it is not installed), can run an
/// `iterative_scan` leg over `strategy`.
///
/// Only pgvector's HNSW index has the setting, and only from 0.8: on an older
/// pgvector the first `SET hnsw.iterative_scan` fails, which would end the
/// whole benchmark rather than skip the one scan that asked for it.
fn supports_iterative_scan(
	extensions: Extensions,
	strategy: &VectorIndexStrategy,
	pgvector_version: Option<&str>,
) -> bool {
	extensions != Extensions::None
		&& matches!(strategy, VectorIndexStrategy::Hnsw { .. })
		&& pgvector_version.is_some_and(|v| {
			let mut parts = v.split('.').map(|p| p.parse::<u32>().unwrap_or(0));
			(parts.next().unwrap_or(0), parts.next().unwrap_or(0)) >= (0, 8)
		})
}

/// Calculate Postgres specific memory allocation
fn calculate_postgres_memory() -> (u64, u64, u64, u64, u64, u64) {
	// Load the system memory
	let memory = Config::new();
	// Use ~50% of recommended cache allocation. Equal fraction to MySQL
	// `innodb_buffer_pool_size` and MariaDB equivalent so all three SQL
	// adapters get the same in-process cache budget under `--optimised`.
	let shared_buffers_gb = (memory.cache_gb / 2).max(1);
	// `effective_cache_size` is a planner hint, not an allocation; it tells
	// Postgres how much memory is available across shared_buffers + OS page
	// cache. Keep it at the full cache budget.
	let effective_cache_gb = memory.cache_gb;
	// Scale work_mem with shared_buffers
	let work_mem_mb = (shared_buffers_gb * 64).max(32);
	// Use 25% of shared_buffers, max 8GB
	let maintenance_work_mem_gb = (shared_buffers_gb / 4).clamp(1, 8);
	// Scale WAL with shared_buffers
	let max_wal_gb = (shared_buffers_gb).clamp(2, 16);
	let min_wal_gb = (max_wal_gb / 4).max(1);
	// Return configuration
	(
		shared_buffers_gb,
		effective_cache_gb,
		work_mem_mb,
		maintenance_work_mem_gb,
		max_wal_gb,
		min_wal_gb,
	)
}

/// Parallel workers Postgres runs at once (`max_parallel_workers`, left at its
/// default of 8).
const MAX_PARALLEL_WORKERS: u64 = 8;

/// Size of the container's `/dev/shm` in MB.
///
/// Postgres keeps `shared_buffers` in an anonymous mapping, but allocates the
/// dynamic shared memory of parallel queries and parallel index builds as
/// POSIX segments in `/dev/shm`. Docker limits that to 64 MB, which a parallel
/// hash or sort sized by an optimised `work_mem` exceeds at once, and the query
/// fails with `could not resize shared memory segment ... No space left on
/// device`.
///
/// Each parallel process may use `work_mem` times `hash_mem_multiplier` (2 by
/// default) for a hash, and an index build adds `maintenance_work_mem`. `/dev/shm`
/// is a tmpfs, so the size is a limit, not a reservation: it is capped at half
/// of the machine's memory, and never smaller than 1 GB.
fn shm_size_mb(work_mem_mb: u64, maintenance_work_mem_mb: u64, total_mb: u64) -> u64 {
	let needed = work_mem_mb * 2 * (MAX_PARALLEL_WORKERS + 1) + maintenance_work_mem_mb;
	needed.min(total_mb / 2).max(1024)
}

/// Stock Postgres: the official image, with no extensions.
///
/// Every image is pinned by digest, because a tag can be rebuilt in place on a
/// new base or package build, and would then run a different server.
pub(crate) fn docker(options: &Benchmark) -> DockerParams {
	docker_params(
		options,
		"postgres:18.6@sha256:e3d24f6906d0760bf4da0dae872415391ededefad23fd471c47dc53b0ddf3c42",
		None,
	)
}

/// Postgres with pgvector: the image the pgvector project publishes, with
/// Postgres 18.6 and pgvector 0.8.7.
///
/// It is not built on the `postgres:18.6` image above. Its Postgres 18.6
/// package is the Debian 12 build (`18.6-1.pgdg12+2`), where the official
/// image's is the Debian 13 build (`18.6-1.pgdg13+2`).
pub(crate) fn docker_pgvector(options: &Benchmark) -> DockerParams {
	docker_params(
		options,
		"pgvector/pgvector:0.8.7-pg18@sha256:c29f30688a9ad961691bdf0ec1650717cc132a5814619d80f80463d6e4c42e47",
		None,
	)
}

/// Postgres with pgvector and pgvectorscale: the [`docker_pgvector`] image,
/// with the official pgvectorscale 0.9.1 package installed and nothing else.
///
/// Timescale publishes pgvectorscale only in its `timescaledb-ha` image, whose
/// Postgres is a different build, so crud-bench builds this image itself from
/// `docker/postgres-pgvectorscale.Dockerfile`. HNSW legs then run on the same
/// server as on `postgres+pgvector`. pgvectorscale needs no preload.
pub(crate) fn docker_pgvectorscale(options: &Benchmark) -> DockerParams {
	docker_params(
		options,
		"crud-bench/postgres-pgvectorscale:0.9.1-pg18",
		Some(include_str!("../../docker/postgres-pgvectorscale.Dockerfile")),
	)
}

/// Docker parameters for a Postgres `image`, built from `dockerfile` if given.
fn docker_params(
	options: &Benchmark,
	image: &'static str,
	dockerfile: Option<&'static str>,
) -> DockerParams {
	// Calculate memory allocation
	let (
		shared_buffers_gb,
		effective_cache_gb,
		work_mem_mb,
		maintenance_work_mem_gb,
		max_wal_gb,
		min_wal_gb,
	) = calculate_postgres_memory();
	// Size `/dev/shm` for the configuration the server runs with. Without
	// `--optimised`, `work_mem` is 4 MB and `maintenance_work_mem` is 64 MB.
	let total_mb = Config::new().total_mb;
	let shm_mb = match options.optimised {
		true => shm_size_mb(work_mem_mb, maintenance_work_mem_gb * 1024, total_mb),
		false => shm_size_mb(4, 64, total_mb),
	};
	// `synchronous_commit=on` makes every commit force a `write(2)` of the WAL
	// to the OS page cache before returning; `fsync` then carries the `--sync`
	// flag: `on` fsyncs that WAL to disk per commit (full durability), `off`
	// skips the fsync but keeps the per-commit page-cache write. The no-`--sync`
	// profile is therefore process-crash safe / power-crash unsafe, matching
	// SurrealDB (RocksDB `sync=never`) and ArcadeDB (`txWALFlush=1`) — rather
	// than `synchronous_commit=off`, which defers the `write(2)` itself and so
	// skips work the other adapters still do. See issue #256.
	let fsync_setting = if options.sync {
		"on"
	} else {
		"off"
	};
	// Return Docker parameters
	DockerParams {
		image,
		pre_args: format!(
			"--ulimit nofile=65536:65536 --shm-size={shm_mb}m -p 127.0.0.1:5432:5432 -e POSTGRES_PASSWORD=postgres"
		),
		post_args: match options.optimised {
			// Optimised configuration
			true => format!(
				"postgres -N 1024 \
				-c shared_buffers={shared_buffers_gb}GB \
				-c effective_cache_size={effective_cache_gb}GB \
				-c work_mem={work_mem_mb}MB \
				-c maintenance_work_mem={maintenance_work_mem_gb}GB \
				-c wal_buffers=16MB \
				-c checkpoint_timeout=15min \
				-c checkpoint_completion_target=0.9 \
				-c random_page_cost=1.1 \
				-c effective_io_concurrency=200 \
				-c min_wal_size={min_wal_gb}GB \
				-c max_wal_size={max_wal_gb}GB \
				-c fsync={fsync_setting} \
				-c synchronous_commit=on"
			),
			// Default configuration
			false => format!(
				"postgres -N 1024 \
				-c fsync={fsync_setting} \
				-c synchronous_commit=on"
			),
		},
		// From Postgres 18 the images keep their data in a versioned directory
		// under `/var/lib/postgresql`, and refuse a mount at the old `data` path.
		data_path: Some("/var/lib/postgresql"),
		dockerfile,
	}
}

/// The extensions a Postgres server has installed, which set the vector
/// indexes it can serve.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Extensions {
	/// Stock Postgres, which has no vector type.
	None,
	/// pgvector, whose `hnsw` index serves HNSW legs.
	Pgvector,
	/// pgvector and pgvectorscale, whose `diskann` index serves DiskANN legs.
	Pgvectorscale,
}

pub(crate) struct PostgresClientProvider(KeyType, Columns, String, Extensions);

impl PostgresClientProvider {
	/// Sets the extensions the server has installed.
	pub(crate) fn with_extensions(self, extensions: Extensions) -> Self {
		Self(self.0, self.1, self.2, extensions)
	}
}

impl BenchmarkEngine<PostgresClient> for PostgresClientProvider {
	/// Initiates a new datastore benchmarking engine
	async fn setup(kt: KeyType, columns: Columns, options: &Benchmark) -> Result<Self> {
		// Get the custom endpoint if specified
		let url = options.endpoint.as_deref().unwrap_or(DEFAULT).to_owned();
		// Create the client provider
		Ok(Self(kt, columns, url, Extensions::None))
	}
	/// Creates a new client for this benchmarking engine
	async fn create_client(&self) -> Result<PostgresClient> {
		// Connect to the database with TLS disabled
		let (client, connection) = tokio_postgres::connect(&self.2, NoTls).await?;
		// Log any errors when the connection is closed
		tokio::spawn(async move {
			if let Err(e) = connection.await {
				eprintln!("connection error: {e}");
			}
		});
		// Create the client
		Ok(PostgresClient {
			client,
			kt: self.0,
			columns: self.1.clone(),
			extensions: self.3,
			iterative_scan_set: AtomicBool::new(false),
		})
	}
}

pub(crate) struct PostgresClient {
	client: Client,
	kt: KeyType,
	columns: Columns,
	/// The extensions the server has installed.
	extensions: Extensions,
	/// Whether this session has had `hnsw.iterative_scan` set by an
	/// `iterative_scan` scan, and so must have it reset to the server's
	/// default before a default one. Tracked rather than reset unconditionally, so a default run
	/// still works against a pgvector older than 0.8, which has no such GUC.
	iterative_scan_set: AtomicBool,
}

impl BenchmarkClient for PostgresClient {
	// The return type when reading a row
	type ReadRow = BenchValue;

	async fn startup(&self) -> Result<()> {
		// Create the extensions when the schema declares a vector column.
		// CREATE EXTENSION IF NOT EXISTS is a no-op when the extension is
		// already present.
		if self.columns.0.iter().any(|(_, t)| matches!(t, ColumnType::FloatVector(_))) {
			match self.extensions {
				// Stock Postgres stores vectors as `REAL[]`, and declines vector scans
				Extensions::None => {}
				Extensions::Pgvector => {
					self.client.batch_execute("CREATE EXTENSION IF NOT EXISTS vector;").await?;
				}
				Extensions::Pgvectorscale => {
					self.client.batch_execute("CREATE EXTENSION IF NOT EXISTS vector;").await?;
					self.client
						.batch_execute("CREATE EXTENSION IF NOT EXISTS vectorscale;")
						.await?;
				}
			}
		}
		if self.columns.0.iter().any(|(_, t)| matches!(t, ColumnType::Point)) {
			self.client
				.batch_execute(
					"CREATE EXTENSION IF NOT EXISTS btree_gist; \
					 CREATE EXTENSION IF NOT EXISTS cube; \
					 CREATE EXTENSION IF NOT EXISTS earthdistance;",
				)
				.await?;
		}
		let id_type = match self.kt {
			KeyType::Integer => "SERIAL",
			KeyType::String26 => "VARCHAR(26)",
			KeyType::String90 => "VARCHAR(90)",
			KeyType::String250 => "VARCHAR(250)",
			KeyType::String506 => "VARCHAR(506)",
			KeyType::Uuid => {
				todo!()
			}
		};
		let fields = self
			.columns
			.0
			.iter()
			.map(|(n, t)| {
				let n = AnsiSqlDialect::escape_field(n.clone());
				match t {
					ColumnType::String => format!("{n} TEXT NOT NULL"),
					ColumnType::Integer => format!("{n} INTEGER NOT NULL"),
					ColumnType::Object => format!("{n} JSONB NOT NULL"),
					ColumnType::Array => format!("{n} JSONB NOT NULL"),
					ColumnType::Float => format!("{n} REAL NOT NULL"),
					ColumnType::DateTime => format!("{n} TIMESTAMP NOT NULL"),
					ColumnType::Uuid => format!("{n} UUID NOT NULL"),
					ColumnType::Decimal => format!("{n} NUMERIC(38, 10) NOT NULL"),
					ColumnType::Bool => format!("{n} BOOL NOT NULL"),
					ColumnType::Bytes => format!("{n} BYTEA NOT NULL"),
					ColumnType::FloatVector(_) if self.extensions == Extensions::None => {
						format!("{n} REAL[] NOT NULL")
					}
					ColumnType::FloatVector(dim) => format!("{n} vector({dim}) NOT NULL"),
					ColumnType::Point => format!("{n} POINT NOT NULL"),
				}
			})
			.collect::<Vec<String>>()
			.join(", ");
		let stm = format!(
			"DROP TABLE IF EXISTS record; CREATE TABLE record ( id {id_type} PRIMARY KEY, {fields});"
		);
		self.client.batch_execute(&stm).await?;
		Ok(())
	}

	async fn create_u32(&self, key: u32, val: BenchValue) -> Result<()> {
		self.create(key as i32, val).await
	}

	async fn create_string(&self, key: String, val: BenchValue) -> Result<()> {
		self.create(key, val).await
	}

	async fn read_u32(&self, key: u32) -> Result<BenchValue> {
		self.read(key as i32).await
	}

	async fn read_string(&self, key: String) -> Result<BenchValue> {
		self.read(key).await
	}

	async fn update_u32(&self, key: u32, val: BenchValue) -> Result<()> {
		self.update(key as i32, val).await
	}

	async fn update_string(&self, key: String, val: BenchValue) -> Result<()> {
		self.update(key, val).await
	}

	async fn delete_u32(&self, key: u32) -> Result<()> {
		self.delete(key as i32).await
	}

	async fn delete_string(&self, key: String) -> Result<()> {
		self.delete(key).await
	}

	async fn build_index(&self, spec: &Index, name: &str) -> Result<()> {
		// COUNT-style indexes have no Postgres equivalent; the indexed scan
		// leg runs the same query as the baseline so the row still populates.
		if spec.index_type.as_deref() == Some("count") {
			return Ok(());
		}
		// Get the unique flag
		let unique = if spec.unique.unwrap_or(false) {
			"UNIQUE"
		} else {
			""
		}
		.to_string();
		// Get the fields
		let fields = PostgresDialect::btree_index_key_list(&self.columns, spec);
		// Surreal-style `tags.*` specs target a JSONB array/object column that the
		// scan filters with the `@>` containment operator — a B-tree cannot serve
		// it, so these columns need a GIN index instead.
		let gin_columns = PostgresDialect::gin_containment_columns(&self.columns, spec);
		// Check if an index type is specified
		let stmt = match &spec.index_type {
			Some(kind) if kind == "fulltext" => {
				// Create a GIN index for full-text search
				let tsvector_expr = if spec.fields.len() == 1 {
					format!("to_tsvector('english', {})", spec.fields[0])
				} else {
					format!("to_tsvector('english', {})", spec.fields.join(" || ' ' || "))
				};
				format!("CREATE INDEX {name} ON record USING GIN ({tsvector_expr})")
			}
			Some(kind) if kind == "spatial" => {
				if spec.unique.unwrap_or(false) {
					bail!(NOT_SUPPORTED_ERROR);
				}
				format!("CREATE INDEX {name} ON record USING GIST ({fields})")
			}
			Some(kind) => {
				format!("CREATE {unique} INDEX {name} ON record USING {kind} ({fields})")
			}
			// Auto-select GIN for JSONB array-containment fields. GIN returns an
			// unordered bitmap, so it indexes only the JSONB column(s) with
			// `jsonb_path_ops`; any companion ordering column (e.g. created_at) is
			// dropped, since it cannot coexist usefully in a GIN index. This makes
			// the `@>` filter index-assisted (the prior B-tree was unusable), though
			// the trailing `ORDER BY ... LIMIT` still forces a Top-N sort.
			None if !gin_columns.is_empty() => {
				let cols = gin_columns
					.iter()
					.map(|c| format!("{c} jsonb_path_ops"))
					.collect::<Vec<_>>()
					.join(", ");
				format!("CREATE INDEX {name} ON record USING GIN ({cols})")
			}
			None => {
				format!("CREATE {unique} INDEX {name} ON record ({fields})")
			}
		};
		// Create the index
		self.client.execute(&stmt, &[]).await?;
		if spec.index_type.as_deref() == Some("spatial") {
			self.client.execute("ANALYZE record", &[]).await?;
		}
		// All ok
		Ok(())
	}

	async fn build_filter_index(
		&self,
		column: &str,
		ty: FilterColumnType,
		name: &str,
	) -> Result<()> {
		// Columns are typed already; a b-tree (or GiST for `Point`) is what lets
		// the planner choose a bitmap scan of the matching rows plus an exact
		// sort over the HNSW scan when the predicate is selective enough.
		let index_type = match ty {
			FilterColumnType::Point => Some("spatial".to_string()),
			_ => None,
		};
		let spec = Index {
			name: None,
			indexed_only: false,
			skip: false,
			fields: vec![column.to_string()],
			unique: None,
			index_type,
		};
		self.build_index(&spec, name).await?;
		// Fresh statistics, or the planner costs the new index blind: straight
		// after a bulk load autovacuum may not have analysed the table yet.
		self.client.execute("ANALYZE record", &[]).await?;
		Ok(())
	}

	async fn drop_filter_index(&self, _column: &str, name: &str) -> Result<()> {
		self.drop_index(name).await
	}

	async fn drop_index(&self, name: &str) -> Result<()> {
		let stmt = format!("DROP INDEX IF EXISTS {name}");
		self.client.execute(&stmt, &[]).await?;
		Ok(())
	}

	async fn scan_u32(&self, scan: &Scan, _ctx: ScanContext) -> Result<usize> {
		self.scan(scan).await
	}

	async fn scan_string(&self, scan: &Scan, _ctx: ScanContext) -> Result<usize> {
		self.scan(scan).await
	}

	async fn build_vector_index(
		&self,
		spec: &Index,
		vq: &VectorQuerySpec,
		_dim: usize,
		name: &str,
	) -> Result<()> {
		// Stock Postgres has no vector index
		if self.extensions == Extensions::None {
			bail!(crate::benchmark::NOT_SUPPORTED_ERROR)
		}
		let fields = spec.fields.join(", ");
		let ops = pgvector_ops_for(vq.distance);
		let stmt = match vq.index_strategy {
			VectorIndexStrategy::Bruteforce => bail!(crate::benchmark::NOT_SUPPORTED_ERROR),
			VectorIndexStrategy::Hnsw {
				m,
				ef_construction,
				..
			} => format!(
				"CREATE INDEX {name} ON record USING hnsw ({fields} {ops}) WITH (m = {m}, ef_construction = {ef_construction})"
			),
			// pgvectorscale has no operator class for L1.
			VectorIndexStrategy::DiskAnn {
				..
			} if self.extensions != Extensions::Pgvectorscale
				|| vq.distance == VectorDistance::Manhattan =>
			{
				bail!(crate::benchmark::NOT_SUPPORTED_ERROR)
			}
			// The index uses the `plain` layout, which searches over the full
			// vectors, so recall follows `l_search`. The default
			// `memory_optimized` layout searches over 2-bit codes, and its
			// recall is set by `diskann.query_rescore` instead, which caps at
			// 1000: at 1M x 768 that reaches only 0.72 recall@10.
			VectorIndexStrategy::DiskAnn {
				degree,
				l_build,
				alpha,
				..
			} => format!(
				"CREATE INDEX {name} ON record USING diskann ({fields} {ops}) WITH (num_neighbors = {degree}, search_list_size = {l_build}, max_alpha = {alpha}, storage_layout = plain)"
			),
		};
		self.client.execute(&stmt, &[]).await?;
		// `hnsw.ef_search` is deliberately not set here. It is a per-session
		// GUC, and this runs on one client while the scan runs on all of them,
		// so setting it here reaches one session in `--clients`. It is applied
		// per leg through `prepare_vector_search` instead, which also lets a
		// sweep vary it over a single index build.
		Ok(())
	}

	/// pgvector takes the HNSW search budget from the `hnsw.ef_search` GUC,
	/// which is per session. Applying it here puts it on every client's own
	/// connection before the leg runs, and lets a sweep change it between legs
	/// without rebuilding the index.
	///
	/// The iterative-scan settings are session state too, and the same sessions
	/// run every scan, so they are applied for every HNSW leg: switched on for
	/// an `iterative_scan` scan and back off for the next default one, which
	/// would otherwise measure the tuned configuration under the default's name.
	async fn prepare_vector_search(&self, vq: &VectorQuerySpec) -> Result<()> {
		let search = vq.index_strategy.search_value();
		match vq.index_strategy {
			VectorIndexStrategy::Hnsw {
				..
			} => {
				self.client.execute(&format!("SET hnsw.ef_search = {search}"), &[]).await?;
				for stmt in iterative_scan_sql(vq, self.iterative_scan_set.load(Ordering::Relaxed))
				{
					self.client.execute(&stmt, &[]).await?;
				}
				self.iterative_scan_set.store(vq.iterative_scan.is_some(), Ordering::Relaxed);
			}
			// pgvectorscale takes the DiskANN search list from its own per-session
			// GUC. The rescore count does not apply to the `plain` layout.
			VectorIndexStrategy::DiskAnn {
				..
			} if self.extensions == Extensions::Pgvectorscale => {
				self.client
					.execute(&format!("SET diskann.query_search_list_size = {search}"), &[])
					.await?;
			}
			_ => {}
		}
		Ok(())
	}

	/// Iterative scans are a pgvector HNSW setting from pgvector 0.8 on;
	/// pgvectorscale's DiskANN, a server without pgvector and an older pgvector
	/// have nothing to apply it to. The version is read from the server, since
	/// `-i` and `-e` can point the run at any pgvector.
	async fn supports_vector_query(&self, vq: &VectorQuerySpec) -> Result<bool> {
		if vq.iterative_scan.is_none() {
			return Ok(true);
		}
		let version: Option<String> = if self.extensions == Extensions::None {
			None
		} else {
			self.client
				.query_opt("SELECT extversion FROM pg_extension WHERE extname = 'vector'", &[])
				.await?
				.map(|row| row.try_get(0))
				.transpose()?
		};
		Ok(supports_iterative_scan(self.extensions, &vq.index_strategy, version.as_deref()))
	}

	async fn scan_vector_u32(
		&self,
		scan: &Scan,
		query: &[f32],
		_ctx: ScanContext,
	) -> Result<Vec<KnnKey>> {
		self.knn_scan(scan, query).await
	}

	async fn scan_vector_string(
		&self,
		scan: &Scan,
		query: &[f32],
		_ctx: ScanContext,
	) -> Result<Vec<KnnKey>> {
		self.knn_scan(scan, query).await
	}

	async fn batch_create_u32(
		&self,
		key_vals: impl Iterator<Item = (u32, BenchValue)> + Send,
	) -> Result<()> {
		self.batch_create(key_vals.map(|(k, v)| (k as i32, v)).collect()).await
	}

	async fn batch_create_string(
		&self,
		key_vals: impl Iterator<Item = (String, BenchValue)> + Send,
	) -> Result<()> {
		self.batch_create(key_vals.collect()).await
	}

	async fn batch_read_u32(&self, keys: impl Iterator<Item = u32> + Send) -> Result<()> {
		self.batch_read(keys.map(|k| k as i32).collect()).await
	}

	async fn batch_read_string(&self, keys: impl Iterator<Item = String> + Send) -> Result<()> {
		self.batch_read(keys.collect()).await
	}

	async fn batch_update_u32(
		&self,
		key_vals: impl Iterator<Item = (u32, BenchValue)> + Send,
	) -> Result<()> {
		self.batch_update(key_vals.map(|(k, v)| (k as i32, v)).collect()).await
	}

	async fn batch_update_string(
		&self,
		key_vals: impl Iterator<Item = (String, BenchValue)> + Send,
	) -> Result<()> {
		self.batch_update(key_vals.collect()).await
	}

	async fn batch_delete_u32(&self, keys: impl Iterator<Item = u32> + Send) -> Result<()> {
		self.batch_delete(keys.map(|k| k as i32).collect()).await
	}

	async fn batch_delete_string(&self, keys: impl Iterator<Item = String> + Send) -> Result<()> {
		self.batch_delete(keys.collect()).await
	}
}

impl PostgresClient {
	/// Bind a value to a parameter of `column_type`. Stock Postgres stores a
	/// vector as `REAL[]`, so the vector is bound as a `float4` array there.
	fn param(
		&self,
		column: &str,
		column_type: &ColumnType,
		v: &BenchValue,
	) -> Result<Box<dyn ToSql + Sync + Send>> {
		match (column_type, v) {
			(ColumnType::FloatVector(dim), BenchValue::FloatVector(vec))
				if self.extensions == Extensions::None =>
			{
				if vec.len() != *dim {
					bail!("column {column}: vector dim mismatch ({} != {dim})", vec.len());
				}
				Ok(Box::new(vec.clone()))
			}
			(ColumnType::FloatVector(dim), BenchValue::Bytes(b))
				if self.extensions == Extensions::None && b.len() == dim * 4 =>
			{
				Ok(Box::new(bytemuck::cast_slice::<u8, f32>(b).to_vec()))
			}
			_ => bench_to_postgres_param(column, column_type, v),
		}
	}

	/// The type a parameter of `column_type` is cast to
	fn column_type(&self, column_type: &ColumnType) -> &'static str {
		match column_type {
			ColumnType::FloatVector(_) if self.extensions == Extensions::None => "REAL[]",
			_ => get_column_type(column_type),
		}
	}

	fn consume(&self, row: Row, columns: bool) -> Result<BenchValue> {
		let mut val: Vec<(String, BenchValue)> = Vec::new();
		match self.kt {
			KeyType::Integer => {
				let v: i32 = row.try_get("id")?;
				val.push(("id".into(), BenchValue::Int(v as i64)));
			}
			KeyType::String26 | KeyType::String90 | KeyType::String250 | KeyType::String506 => {
				let v: String = row.try_get("id")?;
				val.push(("id".into(), BenchValue::String(v)));
			}
			KeyType::Uuid => {
				let v: uuid::Uuid = row.try_get("id")?;
				val.push(("id".into(), BenchValue::Uuid(v)));
			}
		}
		if columns {
			for (n, t) in self.columns.0.iter() {
				let bv = match t {
					ColumnType::Bool => {
						let v: bool = row.try_get(n.as_str())?;
						BenchValue::Bool(v)
					}
					ColumnType::Float => {
						let v: f32 = row.try_get(n.as_str())?;
						BenchValue::Float(v as f64)
					}
					ColumnType::Integer => {
						let v: i32 = row.try_get(n.as_str())?;
						BenchValue::Int(v as i64)
					}
					ColumnType::String => {
						let v: String = row.try_get(n.as_str())?;
						BenchValue::String(v)
					}
					ColumnType::DateTime => {
						let v: NaiveDateTime = row.try_get(n.as_str())?;
						BenchValue::DateTime(Utc.from_utc_datetime(&v))
					}
					ColumnType::Uuid => {
						let v: uuid::Uuid = row.try_get(n.as_str())?;
						BenchValue::Uuid(v)
					}
					ColumnType::Decimal => {
						let v: Decimal = row.try_get(n.as_str())?;
						BenchValue::Decimal(v)
					}
					ColumnType::Bytes => {
						let v: Vec<u8> = row.try_get(n.as_str())?;
						BenchValue::Bytes(v)
					}
					ColumnType::Object | ColumnType::Array => {
						let v: Json<serde_json::Value> = row.try_get(n.as_str())?;
						BenchValue::from(&v.0)
					}
					ColumnType::Point => {
						let v: PgPoint = row.try_get(n.as_str())?;
						BenchValue::Point(v.0, v.1)
					}
					ColumnType::FloatVector(_) if self.extensions == Extensions::None => {
						let v: Vec<f32> = row.try_get(n.as_str())?;
						BenchValue::FloatVector(v)
					}
					ColumnType::FloatVector(_) => {
						let v: pgvector::Vector = row.try_get(n.as_str())?;
						BenchValue::FloatVector(v.to_vec())
					}
				};
				val.push((n.clone(), bv));
			}
		}
		Ok(BenchValue::Object(val))
	}

	async fn create<T>(&self, key: T, val: BenchValue) -> Result<()>
	where
		T: ToSql + Sync + Send,
	{
		let obj = val.into_object()?;
		let (columns, placeholders) = AnsiSqlDialect::create_clause(&self.columns);
		let stm = format!("INSERT INTO record (id, {columns}) VALUES ($1, {placeholders})");
		let mut owned: Vec<Box<dyn ToSql + Sync + Send>> = vec![Box::new(key)];
		for (column, column_type) in &self.columns.0 {
			let v = obj
				.iter()
				.find(|(k, _)| k == column)
				.map(|(_, v)| v)
				.ok_or_else(|| anyhow!("Missing value for column {column}"))?;
			owned.push(self.param(column, column_type, v)?);
		}
		let params: Vec<&(dyn ToSql + Sync)> =
			owned.iter().map(|b| b.as_ref() as &(dyn ToSql + Sync)).collect();
		let res = self.client.execute(&stm, &params).await?;
		assert_eq!(res, 1);
		Ok(())
	}

	async fn read<T>(&self, key: T) -> Result<BenchValue>
	where
		T: ToSql + Sync,
	{
		let stm = "SELECT * FROM record WHERE id=$1";
		let res = self.client.query(stm, &[&key]).await?;
		assert_eq!(res.len(), 1);
		Ok(black_box(self.consume(res.into_iter().next().unwrap(), true)?))
	}

	async fn update<T>(&self, key: T, val: BenchValue) -> Result<()>
	where
		T: ToSql + Sync + Send,
	{
		let obj = val.into_object()?;
		let set = AnsiSqlDialect::update_clause(&self.columns);
		let stm = format!("UPDATE record SET {set} WHERE id = $1");
		let mut owned: Vec<Box<dyn ToSql + Sync + Send>> = vec![Box::new(key)];
		for (column, column_type) in &self.columns.0 {
			let v = obj
				.iter()
				.find(|(k, _)| k == column)
				.map(|(_, v)| v)
				.ok_or_else(|| anyhow!("Missing value for column {column}"))?;
			owned.push(self.param(column, column_type, v)?);
		}
		let params: Vec<&(dyn ToSql + Sync)> =
			owned.iter().map(|b| b.as_ref() as &(dyn ToSql + Sync)).collect();
		let res = self.client.execute(&stm, &params).await?;
		assert_eq!(res, 1);
		Ok(())
	}

	async fn delete<T>(&self, key: T) -> Result<()>
	where
		T: ToSql + Sync,
	{
		let stm = "DELETE FROM record WHERE id=$1";
		let res = self.client.execute(stm, &[&key]).await?;
		assert_eq!(res, 1);
		Ok(())
	}

	async fn scan(&self, scan: &Scan) -> Result<usize> {
		// Extract parameters
		let s = scan.start.map(|s| format!("OFFSET {}", s)).unwrap_or_default();
		let l = scan.limit.map(|s| format!("LIMIT {}", s)).unwrap_or_default();
		let c = PostgresDialect::filter_clause(scan)?;
		let o = AnsiSqlDialect::order_by_clause(scan)?;
		let p = scan.projection()?;
		// Perform the relevant projection scan type
		match p {
			Projection::Id => {
				let stm = format!("SELECT id FROM record {c} {o} {l} {s}");
				let res = self.client.query(&stm, &[]).await?;
				// We use a for loop to iterate over the results, while
				// calling black_box internally. This is necessary as
				// an iterator with `filter_map` or `map` is optimised
				// out by the compiler when calling `count` at the end.
				let mut count = 0;
				for v in res {
					black_box(self.consume(v, false).unwrap());
					count += 1;
				}
				Ok(count)
			}
			Projection::Full => {
				let stm = format!("SELECT * FROM record {c} {o} {l} {s}");
				let res = self.client.query(&stm, &[]).await?;
				// We use a for loop to iterate over the results, while
				// calling black_box internally. This is necessary as
				// an iterator with `filter_map` or `map` is optimised
				// out by the compiler when calling `count` at the end.
				let mut count = 0;
				for v in res {
					black_box(self.consume(v, true).unwrap());
					count += 1;
				}
				Ok(count)
			}
			Projection::Count => {
				let stm = format!("SELECT COUNT(*) FROM (SELECT id FROM record {c} {l} {s})");
				let res = self.client.query(&stm, &[]).await?;
				let count: i64 = res.first().unwrap().get(0);
				Ok(count as usize)
			}
		}
	}

	async fn knn_scan(&self, scan: &Scan, query: &[f32]) -> Result<Vec<KnnKey>> {
		let vq = scan
			.vector_query
			.as_ref()
			.ok_or_else(|| anyhow!("knn_scan: scan `{}` missing vector_query", scan.name))?;
		// Stock Postgres has no vector distance operators
		if self.extensions == Extensions::None {
			bail!(crate::benchmark::NOT_SUPPORTED_ERROR)
		}
		let stm = pgvector_knn_sql(vq);
		let q = pgvector::Vector::from(query.to_vec());
		let res = self.client.query(&stm, &[&q]).await?;
		let mut hits = Vec::with_capacity(res.len());
		for v in res {
			// Materialise the row as any other scan would, then keep its key:
			// recall is scored by identity, so the ids have to come back.
			let row = self.consume(v, false)?;
			hits.push(black_box(KnnKey::from_id_field(&row)?));
		}
		Ok(hits)
	}

	async fn batch_create<T>(&self, key_vals: Vec<(T, BenchValue)>) -> Result<()>
	where
		T: ToSql + Sync,
	{
		// Fetch the columns to insert
		let columns = AnsiSqlDialect::insert_columns(&self.columns);
		// Store the records to insert
		let mut inserts = Vec::with_capacity(key_vals.len());
		// Store the query parameters
		let mut params: Vec<&(dyn ToSql + Sync)> = Vec::new();
		// Store the column values
		let mut values: Vec<Box<dyn ToSql + Sync + Send>> = Vec::new();
		// Store the row index
		let mut index = 1;
		// Iterate over the key-value pairs
		for (_, val) in &key_vals {
			// Add the id placeholder
			let mut row = vec![format!("${index}")];
			index += 1;
			// Process the columns
			if let BenchValue::Object(obj) = val {
				for (column, column_type) in &self.columns.0 {
					// Add the column placeholder
					row.push(format!("${index}"));
					index += 1;
					// Add the column value with proper type conversion
					if let Some(value) = obj.iter().find(|(k, _)| k == column).map(|(_, v)| v) {
						let value = self.param(column, column_type, value)?;
						values.push(value);
					} else {
						return Err(anyhow::anyhow!("Missing value for column {column}"));
					}
				}
			}
			// Add the row to the inserts
			inserts.push(format!("({})", row.join(", ")));
		}
		// Store the param index
		let mut index = 0;
		// Iterate over the key-value pairs
		for (key, val) in &key_vals {
			params.push(key);
			if let BenchValue::Object(_) = val {
				for _ in &self.columns.0 {
					params.push(values[index].as_ref());
					index += 1;
				}
			}
		}
		// Build and execute the INSERT statement
		let stm = format!("INSERT INTO record (id, {columns}) VALUES {}", inserts.join(", "));
		let res = self.client.execute(&stm, &params).await?;
		assert_eq!(res, key_vals.len() as u64);
		Ok(())
	}

	async fn batch_read<T>(&self, keys: Vec<T>) -> Result<()>
	where
		T: ToSql + Sync,
	{
		// Store the record ids
		let params: Vec<&(dyn ToSql + Sync)> =
			keys.iter().map(|k| k as &(dyn ToSql + Sync)).collect();
		// Build the IN clause
		let ids = (1..=keys.len()).map(|i| format!("${i}")).collect::<Vec<String>>().join(", ");
		// Build and execute the SELECT statement
		let stm = format!("SELECT * FROM record WHERE id IN ({ids})");
		let res = self.client.query(&stm, &params).await?;
		assert_eq!(res.len(), keys.len());
		for row in res {
			black_box(self.consume(row, true).unwrap());
		}
		Ok(())
	}

	async fn batch_update<T>(&self, key_vals: Vec<(T, BenchValue)>) -> Result<()>
	where
		T: ToSql + Sync,
	{
		// Store the columns to update
		let columns = self
			.columns
			.0
			.iter()
			.map(|(name, _)| {
				format!("{name} = data.{name}", name = AnsiSqlDialect::escape_field(name.clone()),)
			})
			.collect::<Vec<String>>()
			.join(", ");
		// Store the columns to select
		let fields = format!("id, {}", AnsiSqlDialect::insert_columns(&self.columns));
		// Store the records to insert
		let mut inserts = Vec::with_capacity(key_vals.len());
		// Store the query parameters
		let mut params: Vec<&(dyn ToSql + Sync)> = Vec::new();
		// Store the column values
		let mut values: Vec<Box<dyn ToSql + Sync + Send>> = Vec::new();
		// Store the row index
		let mut index = 1;
		// Iterate over the key-value pairs
		for (_, val) in &key_vals {
			// Start with the key parameter placeholder
			let mut row = vec![format!("${index}::{}", get_key_type(&self.kt))];
			index += 1;
			// Process each column value in the record
			if let BenchValue::Object(obj) = val {
				for (column, column_type) in &self.columns.0 {
					// Add parameter placeholder for this column
					row.push(format!("${index}::{}", self.column_type(column_type)));
					index += 1;
					// Add the column value with proper type conversion
					if let Some(value) = obj.iter().find(|(k, _)| k == column).map(|(_, v)| v) {
						let value = self.param(column, column_type, value)?;
						values.push(value);
					} else {
						return Err(anyhow::anyhow!("Missing value for column {column}"));
					}
				}
			}
			// Add the complete row to the VALUES construct
			inserts.push(format!("({})", row.join(", ")));
		}
		// Store the param index
		let mut index = 0;
		// Iterate over the key-value pairs
		for (key, val) in &key_vals {
			// Add the key as the first parameter
			params.push(key);
			// Add all column values as subsequent parameters
			if let BenchValue::Object(_) = val {
				for _ in &self.columns.0 {
					params.push(values[index].as_ref());
					index += 1;
				}
			}
		}
		// Build and execute the UPDATE statement
		let stm = format!(
			"UPDATE record SET {columns} FROM (VALUES {}) AS data({fields}) WHERE record.id = data.id",
			inserts.join(", "),
		);
		let res = self.client.execute(&stm, &params).await?;
		assert_eq!(res, key_vals.len() as u64);
		Ok(())
	}

	async fn batch_delete<T>(&self, keys: Vec<T>) -> Result<()>
	where
		T: ToSql + Sync,
	{
		// Store the record ids
		let params: Vec<&(dyn ToSql + Sync)> =
			keys.iter().map(|k| k as &(dyn ToSql + Sync)).collect();
		// Build the IN clause
		let ids = (1..=keys.len()).map(|i| format!("${i}")).collect::<Vec<String>>().join(", ");
		// Build and execute the DELETE statement
		let stm = format!("DELETE FROM record WHERE id IN ({ids})");
		let res = self.client.execute(&stm, &params).await?;
		assert_eq!(res as usize, keys.len());
		Ok(())
	}
}

/// Get PostgreSQL type name for explicit casting
fn get_key_type(key_type: &KeyType) -> &'static str {
	match key_type {
		KeyType::Integer => "INTEGER",
		KeyType::String26 => "TEXT",
		KeyType::String90 => "TEXT",
		KeyType::String250 => "TEXT",
		KeyType::String506 => "TEXT",
		KeyType::Uuid => "UUID",
	}
}

/// Get PostgreSQL type name for explicit casting
fn get_column_type(column_type: &ColumnType) -> &'static str {
	match column_type {
		ColumnType::Integer => "INTEGER",
		ColumnType::Float => "REAL",
		ColumnType::Bool => "BOOLEAN",
		ColumnType::String => "TEXT",
		ColumnType::Object => "JSONB",
		ColumnType::Array => "JSONB",
		ColumnType::DateTime => "TIMESTAMP",
		ColumnType::Uuid => "UUID",
		ColumnType::Decimal => "NUMERIC",
		ColumnType::Bytes => "BYTEA",
		ColumnType::FloatVector(_) => "vector",
		ColumnType::Point => "POINT",
	}
}

#[cfg(test)]
mod test {
	use super::{Extensions, iterative_scan_sql, pgvector_knn_sql, supports_iterative_scan};
	use crate::VectorQuerySpec;

	/// Build a resolved [`VectorQuerySpec`] the way the leg expansion hands one
	/// to an adapter: at most one search value and at most one predicate.
	fn spec(strategy: &str, filters: &str) -> VectorQuerySpec {
		let json = format!(
			r#"{{ "field": "embedding", "top_k": 10, "distance": "cosine",
			   "index_strategy": {strategy}, "filters": {filters} }}"#
		);
		serde_json::from_str(&json).expect("spec parses")
	}

	const HNSW: &str = r#"{ "kind": "hnsw", "m": 16, "ef_construction": 200, "ef_search": 64 }"#;

	/// The query vector stays `$1` whatever the predicate looks like — the
	/// filter is inlined precisely so the binding does not have to renumber.
	#[test]
	fn the_query_vector_keeps_its_placeholder() {
		assert_eq!(
			pgvector_knn_sql(&spec(HNSW, "[]")),
			r#"SELECT id FROM record ORDER BY "embedding" <=> $1 LIMIT 10"#
		);
		assert_eq!(
			pgvector_knn_sql(&spec(
				HNSW,
				r#"[{ "name": "sel", "field": "number", "op": "lte", "value": 50 }]"#
			)),
			r#"SELECT id FROM record WHERE "number" <= 50 ORDER BY "embedding" <=> $1 LIMIT 10"#
		);
	}

	/// An `IN` list is parenthesised for ANSI SQL, not bracketed.
	#[test]
	fn an_in_list_uses_sql_brackets() {
		assert_eq!(
			pgvector_knn_sql(&spec(
				HNSW,
				r#"[{ "name": "live", "field": "status", "op": "in", "value": ["draft", "archived"] }]"#
			)),
			r#"SELECT id FROM record WHERE "status" IN ('draft', 'archived') ORDER BY "embedding" <=> $1 LIMIT 10"#
		);
	}

	/// Build a resolved HNSW spec with `iterative` as its `iterative_scan`.
	fn iterative(iterative: &str) -> VectorQuerySpec {
		let json = format!(
			r#"{{ "field": "embedding", "top_k": 10, "distance": "cosine",
			   "index_strategy": {HNSW}, "iterative_scan": {iterative} }}"#
		);
		serde_json::from_str(&json).expect("spec parses")
	}

	/// Iterative scans are session state on a pooled connection: a tuned scan
	/// must not leave them on for the default scan that follows it, and a bound
	/// it did not ask for must not survive from an earlier one.
	#[test]
	fn iterative_scans_are_set_and_switched_back_off() {
		assert_eq!(
			iterative_scan_sql(&iterative(r#"{ "mode": "relaxed_order" }"#), false),
			[
				"SET hnsw.iterative_scan = relaxed_order",
				"RESET hnsw.max_scan_tuples",
				"RESET hnsw.scan_mem_multiplier"
			]
		);
		assert_eq!(
			iterative_scan_sql(
				&iterative(
					r#"{ "mode": "strict_order", "max_scan_tuples": 40000, "scan_mem_multiplier": 2.5 }"#
				),
				true
			),
			[
				"SET hnsw.iterative_scan = strict_order",
				"SET hnsw.max_scan_tuples = 40000",
				"SET hnsw.scan_mem_multiplier = 2.5"
			]
		);
		assert_eq!(
			iterative_scan_sql(&spec(HNSW, "[]"), true),
			[
				"RESET hnsw.iterative_scan",
				"RESET hnsw.max_scan_tuples",
				"RESET hnsw.scan_mem_multiplier"
			]
		);
		// A session that never turned them on is left alone.
		assert!(iterative_scan_sql(&spec(HNSW, "[]"), false).is_empty());
	}

	/// Iterative scans run only where the setting exists: pgvector 0.8 or later,
	/// on its HNSW index. Anywhere else the scan is skipped, not failed.
	#[test]
	fn iterative_scans_need_pgvector_0_8_and_hnsw() {
		let hnsw = spec(HNSW, "[]").index_strategy;
		let diskann = spec(
			r#"{ "kind": "diskann", "degree": 64, "l_build": 100, "alpha": 1.2, "l_search": 100 }"#,
			"[]",
		)
		.index_strategy;
		for version in ["0.8.0", "0.8.7", "0.9", "1.0.0"] {
			assert!(
				supports_iterative_scan(Extensions::Pgvector, &hnsw, Some(version)),
				"{version}"
			);
			assert!(supports_iterative_scan(Extensions::Pgvectorscale, &hnsw, Some(version)));
		}
		for version in ["0.7.4", "0.5.1", "garbage"] {
			assert!(
				!supports_iterative_scan(Extensions::Pgvector, &hnsw, Some(version)),
				"{version}"
			);
		}
		assert!(!supports_iterative_scan(Extensions::Pgvector, &hnsw, None));
		assert!(!supports_iterative_scan(Extensions::None, &hnsw, Some("0.8.7")));
		assert!(!supports_iterative_scan(Extensions::Pgvectorscale, &diskann, Some("0.8.7")));
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn shm_size_covers_parallel_work_mem() {
		// The 62 GB box the 5M run failed on: work_mem=1472MB, maintenance 5 GB
		assert_eq!(shm_size_mb(1472, 5 * 1024, 64_000), 1472 * 2 * 9 + 5 * 1024);
		// A larger budget than the box allows is capped at half of its memory
		assert_eq!(shm_size_mb(1472, 8 * 1024, 62 * 1024), 31 * 1024);
		// A box with room for the full parallel budget
		assert_eq!(shm_size_mb(1472, 8 * 1024, 256 * 1024), 1472 * 2 * 9 + 8 * 1024);
		// The default configuration still gets more than Docker's 64 MB
		assert_eq!(shm_size_mb(4, 64, 62 * 1024), 1024);
	}
}
