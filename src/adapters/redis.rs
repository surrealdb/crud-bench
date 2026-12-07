#![cfg(feature = "redis")]

use crate::benchmark::NOT_SUPPORTED_ERROR;
use crate::docker::DockerParams;
use crate::engine::{BenchmarkClient, BenchmarkEngine, KnnKey, ScanContext, index_poll_interval};
use crate::value::BenchValue;
use crate::valueprovider::{ColumnType, Columns};
use crate::vectorfilter::{
	FilterColumnType, FilterField, FilterFieldKind, redis_field_name, redis_numeric_cell,
};
use crate::{
	Benchmark, Index, KeyType, Projection, Scan, VectorDistance, VectorIndexStrategy,
	VectorQuerySpec,
};
use anyhow::{Result, anyhow, bail};
use futures::StreamExt;
use redis::aio::MultiplexedConnection;
use redis::{AsyncCommands, Client, FromRedisValue, ScanOptions};
use std::hint::black_box;
use std::time::{Duration, Instant};
use tokio::sync::Mutex;
use tokio::time::sleep;

pub const DEFAULT: &str = "redis://:root@127.0.0.1:6379/";

/// Pull `(indexing, percent_indexed, hash_indexing_failures)` out of an
/// `FT.INFO` reply.
///
/// The reply is a flat alternating key/value array under RESP2 and a map under
/// RESP3, and its values mix scalars with nested arrays (`attributes`,
/// `gc_stats`), so walk the pairs rather than converting the whole reply into
/// a map. Absent keys keep their "ready" defaults: an older server that does
/// not report progress should not hang the run.
fn parse_ft_info(v: &redis::Value) -> (i64, f64, i64) {
	let pairs: Vec<(&redis::Value, &redis::Value)> = match v {
		redis::Value::Map(m) => m.iter().map(|(k, v)| (k, v)).collect(),
		redis::Value::Array(a) => a
			.chunks(2)
			.filter_map(|c| match c {
				[k, v] => Some((k, v)),
				_ => None,
			})
			.collect(),
		_ => Vec::new(),
	};
	let (mut indexing, mut fraction, mut failures) = (0i64, 1.0f64, 0i64);
	for (k, val) in pairs {
		let Ok(k) = String::from_redis_value(k) else {
			continue;
		};
		match k.as_str() {
			"indexing" => indexing = i64::from_redis_value(val).unwrap_or(0),
			"percent_indexed" => fraction = f64::from_redis_value(val).unwrap_or(1.0),
			"hash_indexing_failures" => failures = i64::from_redis_value(val).unwrap_or(0),
			_ => {}
		}
	}
	(indexing, fraction, failures)
}

pub(crate) fn docker(options: &Benchmark) -> DockerParams {
	// Redis 6+ supports `io-threads` for network I/O parallelism (command
	// execution itself is still single-threaded). Docs recommend capping at
	// 8 and leaving room for the main thread. With `appendfsync always`
	// (i.e. --sync) the main thread is fsync-bound and the I/O threads sit
	// idle, so we drop back to one thread in that case.
	let io_threads = if options.sync {
		1
	} else {
		num_cpus::get().saturating_sub(1).clamp(2, 8)
	};
	// Persistence: AOF on/off + sync flush. When persisted=true we also
	// disable RDB explicitly so the default snapshot schedule doesn't
	// contend with AOF writes during the benchmark.
	let persistence = match (options.persisted, options.sync) {
		(false, _) => "--appendonly no --save ''".to_string(),
		(true, false) => "--appendonly yes --appendfsync everysec --save ''".to_string(),
		(true, true) => "--appendonly yes --appendfsync always --save ''".to_string(),
	};
	// Memory cap (optimised only) — without one the container OOM-kills
	// rather than evicting; this keeps comparisons deterministic.
	let memory = match options.optimised {
		true => {
			let cache_gb = crate::memory::Config::new().cache_gb.max(1);
			format!("--maxmemory {cache_gb}gb --maxmemory-policy noeviction")
		}
		false => String::new(),
	};
	DockerParams {
		image: "redis",
		pre_args: "-p 127.0.0.1:6379:6379".to_string(),
		post_args: format!(
			"redis-server --requirepass root --io-threads {io_threads} \
			 {persistence} {memory}"
		),
		data_path: Some("/data"),
		dockerfile: None,
	}
}

pub(crate) struct RedisClientProvider {
	url: String,
	vector_field: Option<(String, usize)>,
	filter_fields: Vec<FilterField>,
}

impl BenchmarkEngine<RedisClient> for RedisClientProvider {
	/// Initiates a new datastore benchmarking engine
	async fn setup(_kt: KeyType, columns: Columns, options: &Benchmark) -> Result<Self> {
		let vector_field = columns.0.iter().find_map(|(n, t)| match t {
			ColumnType::FloatVector(dim) => Some((n.clone(), *dim)),
			_ => None,
		});
		Ok(Self {
			url: options.endpoint.as_deref().unwrap_or(DEFAULT).to_owned(),
			vector_field,
			// Filter columns have to be mirrored alongside the embedding from
			// the very first write, which is long before a scan names them —
			// hence taking the set from the run's configuration rather than
			// discovering it when a filtered leg runs.
			filter_fields: options.vector_filter_fields.clone(),
		})
	}
	/// Creates a new client for this benchmarking engine
	async fn create_client(&self) -> Result<RedisClient> {
		let client = Client::open(self.url.as_str())?;
		Ok(RedisClient {
			conn_iter: Mutex::new(client.get_multiplexed_async_connection().await?),
			conn_record: Mutex::new(client.get_multiplexed_async_connection().await?),
			vector_field: self.vector_field.clone(),
			filter_fields: self.filter_fields.clone(),
		})
	}
}

pub(crate) struct RedisClient {
	conn_iter: Mutex<MultiplexedConnection>,
	conn_record: Mutex<MultiplexedConnection>,
	/// `(field_name, dim)` when the schema declares a vector column. When set,
	/// CRUD operations dual-write the vector bytes to a `vec:{key}` HASH so the
	/// Redis Stack `FT.CREATE` index can target a per-key indexed payload.
	vector_field: Option<(String, usize)>,
	/// Columns any filtered KNN leg tests, mirrored into the same `vec:{key}`
	/// HASH as the embedding.
	///
	/// RediSearch can only filter on attributes of the indexed document, and
	/// the indexed document here is the mirror, not the primary record — so a
	/// filter column that is not mirrored does not produce an error, it
	/// produces a query that matches nothing.
	filter_fields: Vec<FilterField>,
}

impl BenchmarkClient for RedisClient {
	// The return type when reading a row
	type ReadRow = BenchValue;

	async fn create_u32(&self, key: u32, val: BenchValue) -> Result<()> {
		self.maybe_write_vector(&key.to_string(), &val).await?;
		let val = val.encode()?;
		let _: () = self.conn_record.lock().await.set(key, val).await?;
		Ok(())
	}

	async fn create_string(&self, key: String, val: BenchValue) -> Result<()> {
		self.maybe_write_vector(&key, &val).await?;
		let val = val.encode()?;
		let _: () = self.conn_record.lock().await.set(key, val).await?;
		Ok(())
	}

	async fn read_u32(&self, key: u32) -> Result<BenchValue> {
		let val: Vec<u8> = self.conn_record.lock().await.get(key).await?;
		assert!(!val.is_empty());
		let val = BenchValue::decode(&val)?;
		Ok(black_box(val))
	}

	async fn read_string(&self, key: String) -> Result<BenchValue> {
		let val: Vec<u8> = self.conn_record.lock().await.get(key).await?;
		assert!(!val.is_empty());
		let val = BenchValue::decode(&val)?;
		Ok(black_box(val))
	}

	async fn update_u32(&self, key: u32, val: BenchValue) -> Result<()> {
		self.maybe_write_vector(&key.to_string(), &val).await?;
		let val = val.encode()?;
		let _: () = self.conn_record.lock().await.set(key, val).await?;
		Ok(())
	}

	async fn update_string(&self, key: String, val: BenchValue) -> Result<()> {
		self.maybe_write_vector(&key, &val).await?;
		let val = val.encode()?;
		let _: () = self.conn_record.lock().await.set(key, val).await?;
		Ok(())
	}

	async fn delete_u32(&self, key: u32) -> Result<()> {
		self.maybe_delete_vector(&key.to_string()).await?;
		let _: () = self.conn_record.lock().await.del(key).await?;
		Ok(())
	}

	async fn delete_string(&self, key: String) -> Result<()> {
		self.maybe_delete_vector(&key).await?;
		let _: () = self.conn_record.lock().await.del(key).await?;
		Ok(())
	}

	async fn scan_u32(&self, scan: &Scan, _ctx: ScanContext) -> Result<usize> {
		self.scan_bytes(scan).await
	}

	async fn scan_string(&self, scan: &Scan, _ctx: ScanContext) -> Result<usize> {
		self.scan_bytes(scan).await
	}

	async fn build_filter_index(
		&self,
		_column: &str,
		_ty: FilterColumnType,
		_name: &str,
	) -> Result<()> {
		// Already done: every filter column is declared NUMERIC or TAG in the
		// vector index's own schema at `FT.CREATE`, and the hybrid query applies
		// the predicate from those fields before the KNN. A `filter_index` scan
		// therefore measures the same configuration as the default one — which
		// is the honest result for an engine that always indexes them.
		Ok(())
	}

	async fn build_vector_index(
		&self,
		_spec: &Index,
		vq: &VectorQuerySpec,
		dim: usize,
		name: &str,
	) -> Result<()> {
		let Some(metric) = redis_distance_metric(vq.distance) else {
			// Redis Stack lacks a native L1/Manhattan metric — refuse to
			// silently substitute another metric (which would produce
			// incorrect KNN results) and let the framework skip the run.
			bail!(NOT_SUPPORTED_ERROR);
		};
		// Build the parameter list for the `VECTOR <algo> <count> …`
		// portion of `FT.CREATE`. Each token must be a separate Redis
		// command argument — passing the whole string as one arg sends
		// it as a single token and the server rejects it with
		// "Bad: arguments for vector similarity number of parameters".
		let dim_s = dim.to_string();
		let (algo, vector_params): (&'static str, Vec<String>) = match vq.index_strategy {
			VectorIndexStrategy::Bruteforce => (
				"FLAT",
				vec![
					"6".into(),
					"TYPE".into(),
					"FLOAT32".into(),
					"DIM".into(),
					dim_s,
					"DISTANCE_METRIC".into(),
					metric.into(),
				],
			),
			VectorIndexStrategy::Hnsw {
				m,
				ef_construction,
				..
			} => (
				"HNSW",
				vec![
					"10".into(),
					"TYPE".into(),
					"FLOAT32".into(),
					"DIM".into(),
					dim_s,
					"DISTANCE_METRIC".into(),
					metric.into(),
					"M".into(),
					m.to_string(),
					"EF_CONSTRUCTION".into(),
					ef_construction.to_string(),
					// EF_RUNTIME is deliberately not set here: as an index
					// attribute it would pin the search budget to the build, so
					// a sweep would need one index per point. The KNN query
					// carries it instead.
				],
			),
			VectorIndexStrategy::DiskAnn {
				..
			} => bail!(NOT_SUPPORTED_ERROR),
		};
		// Drop any leftover index with the same name and (re)create.
		let mut conn = self.conn_record.lock().await;
		let _: () =
			redis::cmd("FT.DROPINDEX").arg(name).query_async(&mut *conn).await.unwrap_or(());
		let mut create = redis::cmd("FT.CREATE");
		create
			.arg(name)
			.arg("ON")
			.arg("HASH")
			.arg("PREFIX")
			.arg(1)
			.arg("vec:")
			.arg("SCHEMA")
			.arg("v")
			.arg("VECTOR")
			.arg(algo);
		for p in &vector_params {
			create.arg(p.as_str());
		}
		// Filter columns join the same schema. RediSearch can only filter on
		// declared attributes, so a column left out here is not a query error —
		// the query parses, matches nothing, and reports zero recall against a
		// perfectly good index.
		for field in &self.filter_fields {
			create.arg(redis_field_name(&field.name));
			match field.kind {
				FilterFieldKind::Numeric => {
					create.arg("NUMERIC");
				}
				FilterFieldKind::Tag => {
					// CASESENSITIVE keeps RediSearch's notion of tag equality
					// identical to the harness's, which compares strings byte
					// for byte. Without it RediSearch folds case on both sides
					// and would admit rows the answer key excludes — a
					// systematic recall error that looks like an index fault.
					create.arg("TAG").arg("CASESENSITIVE");
				}
				FilterFieldKind::Geo => {
					create.arg("GEO");
				}
			}
		}
		let _: () = create.query_async(&mut *conn).await?;
		Ok(())
	}

	/// RediSearch populates an index in the background: `FT.CREATE` returns as
	/// soon as the definition is accepted and documents stream in afterwards.
	/// Querying before that finishes searches a partial index, and — because
	/// the answers come back fast and well-formed — it reads as a *quality*
	/// result rather than an unfinished one.
	///
	/// Measured, before this existed: a KNN sweep over 100k rows scored recall
	/// 0.047, 0.625, 0.993, 0.999, 1.000 across successive legs, climbing with
	/// wall-clock as the indexer caught up rather than with `ef_search`, while
	/// the exact (FLAT) leg scored 0.268 where exact search must score 1.000.
	/// Latency fell as the search budget rose, which is backwards. None of it
	/// was a property of Redis.
	///
	/// Called inside the timed build. `FT.CREATE` returns before a single
	/// document is indexed, so without this wait Redis's build time is the
	/// time to accept a schema — 1 ms at 1M rows — and cannot sit in a column
	/// beside an engine whose build call does the indexing. `timeout` is the
	/// caller's remaining budget from `--operation-timeout`.
	async fn await_index_queryable(&self, name: &str, timeout: Duration) -> Result<()> {
		let started = Instant::now();
		let mut conn = self.conn_record.lock().await;
		loop {
			let info: redis::Value =
				redis::cmd("FT.INFO").arg(name).query_async(&mut *conn).await?;
			let (indexing, fraction, failures) = parse_ft_info(&info);
			// A document the index rejected is one the ground truth still
			// expects, so recall would be scored against a corpus the index
			// never saw. Fail rather than report that as a quality gap.
			if failures > 0 {
				bail!(
					"index {name}: {failures} documents failed to index; \
					 KNN recall would be scored against rows the index never saw"
				);
			}
			// Both conditions: `indexing` can still read 0 in the moment
			// between `FT.CREATE` returning and the backgroundered build
			// starting, and `percent_indexed` alone does not cover the tail.
			if indexing == 0 && fraction >= 1.0 {
				return Ok(());
			}
			if started.elapsed() > timeout {
				bail!(
					"index {name}: still building after {:?} ({:.1}% indexed); \
					 a KNN scan now would query a partial index. Raise --operation-timeout \
					 to wait longer",
					started.elapsed(),
					fraction * 100.0,
				);
			}
			sleep(index_poll_interval(started.elapsed())).await;
		}
	}

	async fn scan_vector_u32(
		&self,
		scan: &Scan,
		query: &[f32],
		_ctx: ScanContext,
	) -> Result<Vec<KnnKey>> {
		let hits = self.knn_scan(scan, query).await?;
		hits.into_iter()
			.map(|k| {
				k.parse::<u32>()
					.map(KnnKey::Integer)
					.map_err(|e| anyhow!("redis: knn hit {k:?} is not a numeric key: {e}"))
			})
			.collect()
	}

	async fn scan_vector_string(
		&self,
		scan: &Scan,
		query: &[f32],
		_ctx: ScanContext,
	) -> Result<Vec<KnnKey>> {
		Ok(self.knn_scan(scan, query).await?.into_iter().map(KnnKey::Text).collect())
	}

	async fn batch_create_u32(
		&self,
		key_vals: impl Iterator<Item = (u32, BenchValue)> + Send,
	) -> Result<()> {
		// Build the SET pipeline
		let mut conn = self.conn_record.lock().await;
		let mut pipe = redis::pipe();
		for (k, v) in key_vals {
			pipe.cmd("SET").arg(k).arg(v.encode()?).ignore();
		}
		// Execute the pipeline
		pipe.exec_async(&mut *conn).await?;
		Ok(())
	}

	async fn batch_create_string(
		&self,
		key_vals: impl Iterator<Item = (String, BenchValue)> + Send,
	) -> Result<()> {
		// Build the SET pipeline
		let mut conn = self.conn_record.lock().await;
		let mut pipe = redis::pipe();
		for (k, v) in key_vals {
			pipe.cmd("SET").arg(k).arg(v.encode()?).ignore();
		}
		// Execute the pipeline
		pipe.exec_async(&mut *conn).await?;
		Ok(())
	}

	async fn batch_read_u32(&self, keys: impl Iterator<Item = u32> + Send) -> Result<()> {
		// Build the GET pipeline
		let mut conn = self.conn_record.lock().await;
		let mut pipe = redis::pipe();
		let mut count = 0usize;
		for k in keys {
			pipe.cmd("GET").arg(k);
			count += 1;
		}
		// Execute the pipeline and inspect the responses
		let vals: Vec<Option<Vec<u8>>> = pipe.query_async(&mut *conn).await?;
		assert_eq!(vals.len(), count);
		for v in vals {
			let v = v.ok_or_else(|| anyhow!("missing key"))?;
			assert!(!v.is_empty());
			black_box(v);
		}
		Ok(())
	}

	async fn batch_read_string(&self, keys: impl Iterator<Item = String> + Send) -> Result<()> {
		// Build the GET pipeline
		let mut conn = self.conn_record.lock().await;
		let mut pipe = redis::pipe();
		let mut count = 0usize;
		for k in keys {
			pipe.cmd("GET").arg(k);
			count += 1;
		}
		// Execute the pipeline and inspect the responses
		let vals: Vec<Option<Vec<u8>>> = pipe.query_async(&mut *conn).await?;
		assert_eq!(vals.len(), count);
		for v in vals {
			let v = v.ok_or_else(|| anyhow!("missing key"))?;
			assert!(!v.is_empty());
			black_box(v);
		}
		Ok(())
	}

	async fn batch_update_u32(
		&self,
		key_vals: impl Iterator<Item = (u32, BenchValue)> + Send,
	) -> Result<()> {
		// SET overwrites in Redis, so update has identical wire shape to create.
		self.batch_create_u32(key_vals).await
	}

	async fn batch_update_string(
		&self,
		key_vals: impl Iterator<Item = (String, BenchValue)> + Send,
	) -> Result<()> {
		// SET overwrites in Redis, so update has identical wire shape to create.
		self.batch_create_string(key_vals).await
	}

	async fn batch_delete_u32(&self, keys: impl Iterator<Item = u32> + Send) -> Result<()> {
		// Build the DEL pipeline. When a vector column is declared, pair each
		// primary `DEL k` with a `DEL vec:{k}` so the `vec:{key}` HASH mirror
		// (written by `maybe_write_vector`) is cleaned up in the same
		// round-trip — otherwise the delete phase leaves stale embeddings
		// behind in the `vec:` namespace.
		let has_vec = self.vector_field.is_some();
		let mut conn = self.conn_record.lock().await;
		let mut pipe = redis::pipe();
		for k in keys {
			if has_vec {
				pipe.cmd("DEL").arg(format!("vec:{k}")).ignore();
			}
			pipe.cmd("DEL").arg(k).ignore();
		}
		// Execute the pipeline
		pipe.exec_async(&mut *conn).await?;
		Ok(())
	}

	async fn batch_delete_string(&self, keys: impl Iterator<Item = String> + Send) -> Result<()> {
		// See `batch_delete_u32` — same dual-DEL pattern.
		let has_vec = self.vector_field.is_some();
		let mut conn = self.conn_record.lock().await;
		let mut pipe = redis::pipe();
		for k in keys {
			if has_vec {
				pipe.cmd("DEL").arg(format!("vec:{k}")).ignore();
			}
			pipe.cmd("DEL").arg(k).ignore();
		}
		// Execute the pipeline
		pipe.exec_async(&mut *conn).await?;
		Ok(())
	}
}

/// Build the `FT.SEARCH` query argument for a resolved vector query.
///
/// Pure, so the query can be asserted without a server. RediSearch puts the
/// predicate in front of the KNN clause, which makes this a *hybrid* query: the
/// engine decides for itself whether to narrow the candidate set first or run
/// the KNN and filter after, and which it picks is precisely what a filtered
/// benchmark is measuring.
fn redis_knn_query(vq: &VectorQuerySpec, fields: &[FilterField]) -> Result<String> {
	let k = vq.top_k;
	let prefilter = match vq.filter() {
		Some(f) => format!("({})", f.to_redis(fields)?),
		None => "*".to_string(),
	};
	Ok(match vq.index_strategy {
		// Bruteforce is a FLAT index — an exact scan with no search budget to
		// set.
		VectorIndexStrategy::Bruteforce => format!("{prefilter}=>[KNN {k} @v $q AS score]"),
		_ => {
			let ef = vq.index_strategy.search_value();
			format!("{prefilter}=>[KNN {k} @v $q EF_RUNTIME {ef} AS score]")
		}
	})
}

/// Render one filter column's value for the `vec:{key}` mirror.
///
/// The stored form is the raw value — escaping belongs to query syntax, not to
/// storage — so a tag written here is matched by the escaped term
/// `VectorFilter::to_redis` produces.
fn redis_filter_cell(cell: &BenchValue, field: &FilterField) -> Result<String> {
	Ok(match (field.kind, cell) {
		(FilterFieldKind::Numeric, BenchValue::Int(i)) => i.to_string(),
		(FilterFieldKind::Numeric, BenchValue::UInt(u)) => u.to_string(),
		(FilterFieldKind::Numeric, BenchValue::Float(f)) => f.to_string(),
		(FilterFieldKind::Numeric, cell @ (BenchValue::DateTime(_) | BenchValue::Decimal(_))) => {
			match redis_numeric_cell(cell) {
				Some(text) => text?,
				None => unreachable!("a datetime or decimal cell has a numeric form"),
			}
		}
		(FilterFieldKind::Tag, BenchValue::String(t)) => t.clone(),
		(FilterFieldKind::Tag, BenchValue::Bool(b)) => b.to_string(),
		(FilterFieldKind::Geo, BenchValue::Point(lon, lat)) => format!("{lon},{lat}"),
		(kind, other) => bail!(
			"redis: filter field `{}` is declared {kind:?} but the row holds {other:?}",
			field.name
		),
	})
}

/// Map the benchmark's distance enum to Redis Stack's distance metric keyword.
///
/// Returns `None` for metrics Redis Stack does not implement natively — the
/// caller is responsible for surfacing this as `NOT_SUPPORTED_ERROR` rather
/// than silently substituting another metric (which would corrupt the
/// reported KNN results).
fn redis_distance_metric(d: VectorDistance) -> Option<&'static str> {
	match d {
		VectorDistance::Cosine => Some("COSINE"),
		VectorDistance::Euclidean => Some("L2"),
		VectorDistance::InnerProduct => Some("IP"),
		// Redis Stack has no native L1 / Manhattan.
		VectorDistance::Manhattan => None,
	}
}

impl RedisClient {
	/// Dual-write the embedding bytes to `vec:{key}` HASH so the FT vector
	/// index can target a dedicated key prefix. No-op when the schema does
	/// not declare a vector column.
	async fn maybe_write_vector(&self, key: &str, val: &BenchValue) -> Result<()> {
		let Some((field, dim)) = self.vector_field.as_ref() else {
			return Ok(());
		};
		let inner =
			val.get_field(field).ok_or_else(|| anyhow!("redis: missing vector field `{field}`"))?;
		let v = inner
			.as_float_vector()
			.ok_or_else(|| anyhow!("redis: field `{field}` is not a FloatVector"))?;
		if v.len() != *dim {
			bail!("redis: vector dim mismatch ({}, expected {dim})", v.len());
		}
		let bytes: &[u8] = bytemuck::cast_slice(v);
		let hkey = format!("vec:{key}");
		let mut cmd = redis::cmd("HSET");
		cmd.arg(hkey).arg("v").arg(bytes);
		// Filter columns ride in the same HSET rather than a second round trip:
		// the mirror has to stay consistent with the record, and one command
		// makes that atomic instead of merely likely.
		for field in &self.filter_fields {
			let cell = val
				.get_field(&field.name)
				.ok_or_else(|| anyhow!("redis: missing filter field `{}`", field.name))?;
			cmd.arg(redis_field_name(&field.name)).arg(redis_filter_cell(cell, field)?);
		}
		let mut conn = self.conn_record.lock().await;
		let _: () = cmd.query_async(&mut *conn).await?;
		Ok(())
	}

	/// Mirror of `maybe_write_vector` for the delete path: drops the
	/// `vec:{key}` HASH so the embedding doesn't outlive the primary record.
	/// No-op when the schema does not declare a vector column.
	async fn maybe_delete_vector(&self, key: &str) -> Result<()> {
		if self.vector_field.is_none() {
			return Ok(());
		}
		let hkey = format!("vec:{key}");
		let mut conn = self.conn_record.lock().await;
		let _: () = redis::cmd("DEL").arg(hkey).query_async(&mut *conn).await?;
		Ok(())
	}

	/// Run the KNN query and return the raw document keys, best-first.
	async fn knn_scan(&self, scan: &Scan, query: &[f32]) -> Result<Vec<String>> {
		let vq = scan
			.vector_query
			.as_ref()
			.ok_or_else(|| anyhow!("knn_scan: scan `{}` missing vector_query", scan.name))?;
		let k = vq.top_k;
		let bytes: &[u8] = bytemuck::cast_slice(query);
		// A comparison on a column that was never mirrored would quietly match
		// nothing, so the rendering refuses it and the leg is skipped.
		let query_arg = redis_knn_query(vq, &self.filter_fields)?;
		let mut conn = self.conn_record.lock().await;
		let res: redis::Value = redis::cmd("FT.SEARCH")
			.arg(&scan.id)
			.arg(query_arg)
			.arg("PARAMS")
			.arg(2)
			.arg("q")
			.arg(bytes)
			.arg("DIALECT")
			.arg(2)
			.arg("LIMIT")
			.arg(0)
			.arg(k)
			.arg("RETURN")
			.arg(0)
			.query_async(&mut *conn)
			.await?;
		// FT.SEARCH returns `[total, key1, key2, ...]` (with RETURN 0). The keys
		// after the count are the hits, in rank order; recall scores by
		// identity so they are what we return.
		if let redis::Value::Array(items) = &res
			&& matches!(items.first(), Some(redis::Value::Int(_)))
		{
			let mut hits = Vec::with_capacity(k);
			for item in items.iter().skip(1) {
				let raw = match item {
					redis::Value::BulkString(b) => String::from_utf8_lossy(b).into_owned(),
					redis::Value::SimpleString(t) => t.clone(),
					// Anything else at this position is a field payload, not a
					// document key — `RETURN 0` should prevent it.
					_ => continue,
				};
				// Documents live in the `vec:{key}` mirror the CRUD paths
				// dual-write, so strip that prefix back off.
				hits.push(raw.strip_prefix("vec:").unwrap_or(&raw).to_string());
			}
			hits.truncate(k);
			return Ok(hits);
		}
		bail!("knn scan: unexpected FT.SEARCH response shape: {res:?}")
	}

	async fn scan_bytes(&self, scan: &Scan) -> Result<usize> {
		// Conditional scans are not supported
		if scan.condition.is_some() {
			bail!(NOT_SUPPORTED_ERROR);
		}
		// Extract parameters
		let s = scan.start.unwrap_or(0);
		let l = scan.limit.unwrap_or(usize::MAX);
		let p = scan.projection()?;
		// Get the two connection types
		let mut conn_iter = self.conn_iter.lock().await;
		let mut conn_record = self.conn_record.lock().await;
		// Configure the scan options for improved iteration.
		// `MATCH [^v]*` excludes the parallel `vec:{key}` HASH mirror that
		// the vector benchmark dual-writes (see `maybe_write_vector`). Data
		// keys generated by `keyprovider` only ever start with digits or
		// hex chars (`0`-`9`, `a`-`f`), so excluding `v` is unambiguous.
		// Note: Redis glob uses `[^set]` for negation (server-side
		// `stringmatchlen`), not the shell-style `[!set]`.
		let opts = ScanOptions::default().with_count(5000).with_pattern("[^v]*");
		// Create an iterator starting at the beginning
		let mut iter = conn_iter.scan_options::<String>(opts).await?.skip(s);
		// Perform the relevant projection scan type
		match p {
			Projection::Id => {
				// We use a for loop to iterate over the results, while
				// calling black_box internally. This is necessary as
				// an iterator with `filter_map` or `map` is optimised
				// out by the compiler when calling `count` at the end.
				let mut count = 0;
				for _ in 0..l {
					if let Some(k) = iter.next().await {
						black_box(k);
						count += 1;
					} else {
						break;
					}
				}
				Ok(count)
			}
			Projection::Full => {
				// We use a for loop to iterate over the results, while
				// calling black_box internally. This is necessary as
				// an iterator with `filter_map` or `map` is optimised
				// out by the compiler when calling `count` at the end.
				let mut count = 0;
				while let Some(k) = iter.next().await {
					let v: Vec<u8> = conn_record.get(k).await?;
					black_box(v);
					count += 1;
					if count >= l {
						break;
					}
				}
				Ok(count)
			}
			Projection::Count => match scan.limit {
				// Full count queries are too slow
				None => bail!(NOT_SUPPORTED_ERROR),
				Some(l) => Ok(iter.take(l).count().await),
			},
		}
	}
}

#[cfg(test)]
mod test {
	use super::{parse_ft_info, redis_knn_query};
	use crate::VectorQuerySpec;
	use crate::vectorfilter::{FilterField, FilterFieldKind};
	use redis::Value;

	/// The mirror a run filtering on `number` and `status` sets up.
	fn mirrored() -> Vec<FilterField> {
		vec![
			FilterField {
				name: "number".into(),
				kind: FilterFieldKind::Numeric,
			},
			FilterField {
				name: "status".into(),
				kind: FilterFieldKind::Tag,
			},
		]
	}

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
	const FLAT: &str = r#"{ "kind": "bruteforce" }"#;

	/// An unfiltered query keeps the `*` prefilter, so the FLAT and HNSW forms
	/// are unchanged by the filter machinery.
	#[test]
	fn unfiltered_queries_are_unchanged() {
		assert_eq!(redis_knn_query(&spec(FLAT, "[]"), &[]).unwrap(), "*=>[KNN 10 @v $q AS score]");
		assert_eq!(
			redis_knn_query(&spec(HNSW, "[]"), &[]).unwrap(),
			"*=>[KNN 10 @v $q EF_RUNTIME 64 AS score]"
		);
	}

	/// A predicate becomes the hybrid query's prefilter, over the mirrored
	/// `f_`-prefixed attribute rather than the raw column name.
	#[test]
	fn a_filter_becomes_the_hybrid_prefilter() {
		assert_eq!(
			redis_knn_query(
				&spec(HNSW, r#"[{ "name": "s", "field": "number", "op": "lte", "value": 50 }]"#),
				&mirrored()
			)
			.unwrap(),
			"(@f_number:[-inf 50])=>[KNN 10 @v $q EF_RUNTIME 64 AS score]"
		);
		assert_eq!(
			redis_knn_query(
				&spec(
					FLAT,
					r#"[{ "name": "l", "field": "status", "op": "in", "value": ["draft", "archived"] }]"#
				),
				&mirrored()
			)
			.unwrap(),
			"(@f_status:{draft|archived})=>[KNN 10 @v $q AS score]"
		);
		// A compound is one parenthesised group in front of the KNN clause.
		assert_eq!(
			redis_knn_query(
				&spec(
					FLAT,
					r#"[{ "name": "c", "or": [
						{ "field": "number", "op": "lte", "value": 50 },
						{ "not": { "field": "status", "op": "eq", "value": "draft" } }
					] }]"#
				),
				&mirrored()
			)
			.unwrap(),
			"((@f_number:[-inf 50] | -(@f_status:{draft})))=>[KNN 10 @v $q AS score]"
		);
		// `ne` under `or` negates one term, inside the union's group.
		assert_eq!(
			redis_knn_query(
				&spec(
					FLAT,
					r#"[{ "name": "c", "or": [
						{ "field": "status", "op": "ne", "value": "draft" },
						{ "field": "number", "op": "ne", "value": 50 }
					] }]"#
				),
				&mirrored()
			)
			.unwrap(),
			"((-@f_status:{draft} | -@f_number:[50 50]))=>[KNN 10 @v $q AS score]"
		);
		// Negation is rendered as written, not rewritten: a double negation
		// keeps both groups.
		assert_eq!(
			redis_knn_query(
				&spec(
					FLAT,
					r#"[{ "name": "c", "not": { "not": { "or": [
						{ "field": "status", "op": "eq", "value": "draft" },
						{ "field": "number", "op": "gt", "value": 50 }
					] } } }]"#
				),
				&mirrored()
			)
			.unwrap(),
			"(-(-((@f_status:{draft} | @f_number:[(50 +inf]))))=>[KNN 10 @v $q AS score]"
		);
	}

	/// A predicate whose column was never mirrored must not render into a query
	/// that matches nothing — the caller skips instead.
	#[test]
	fn an_unmirrored_column_is_refused() {
		assert!(
			redis_knn_query(
				&spec(HNSW, r#"[{ "name": "s", "field": "number", "op": "lte", "value": 50 }]"#),
				&[]
			)
			.is_err()
		);
		// Nor may one comparison of a compound reach past the mirror.
		assert!(
			redis_knn_query(
				&spec(
					HNSW,
					r#"[{ "name": "c", "and": [
						{ "field": "number", "op": "lte", "value": 50 },
						{ "field": "active", "op": "eq", "value": true }
					] }]"#
				),
				&mirrored()
			)
			.is_err()
		);
	}

	fn bulk(s: &str) -> Value {
		Value::BulkString(s.as_bytes().to_vec())
	}

	/// RESP2: `FT.INFO` answers as one flat alternating key/value array.
	#[test]
	fn reads_progress_from_a_resp2_array() {
		let v = Value::Array(vec![
			bulk("index_name"),
			bulk("vector_ann"),
			bulk("indexing"),
			Value::Int(1),
			bulk("percent_indexed"),
			bulk("0.42"),
			bulk("hash_indexing_failures"),
			Value::Int(0),
		]);
		assert_eq!(parse_ft_info(&v), (1, 0.42, 0));
	}

	/// RESP3 hands the same content back as a map.
	#[test]
	fn reads_progress_from_a_resp3_map() {
		let v = Value::Map(vec![
			(bulk("indexing"), Value::Int(0)),
			(bulk("percent_indexed"), Value::Double(1.0)),
			(bulk("hash_indexing_failures"), Value::Int(0)),
		]);
		assert_eq!(parse_ft_info(&v), (0, 1.0, 0));
	}

	/// Nested values (`attributes`, `gc_stats`) sit in the same reply and must
	/// not derail the walk — this is why the reply is not simply converted
	/// into a map of strings.
	#[test]
	fn tolerates_nested_values_between_the_keys() {
		let v = Value::Array(vec![
			bulk("attributes"),
			Value::Array(vec![bulk("identifier"), bulk("v")]),
			bulk("indexing"),
			Value::Int(1),
			bulk("gc_stats"),
			Value::Array(vec![bulk("bytes_collected"), Value::Int(0)]),
			bulk("percent_indexed"),
			bulk("0.9"),
		]);
		assert_eq!(parse_ft_info(&v), (1, 0.9, 0));
	}

	/// A server that does not report progress must not hang the run: absent
	/// keys mean "ready", not "wait forever".
	#[test]
	fn absent_keys_default_to_ready() {
		let v = Value::Array(vec![bulk("index_name"), bulk("vector_ann")]);
		assert_eq!(parse_ft_info(&v), (0, 1.0, 0));
	}

	/// Documents the index rejected are rows ground truth still expects, so
	/// the count has to survive parsing for the caller to fail on it.
	#[test]
	fn surfaces_indexing_failures() {
		let v = Value::Array(vec![
			bulk("indexing"),
			Value::Int(0),
			bulk("percent_indexed"),
			bulk("1"),
			bulk("hash_indexing_failures"),
			Value::Int(17),
		]);
		assert_eq!(parse_ft_info(&v), (0, 1.0, 17));
	}
}
