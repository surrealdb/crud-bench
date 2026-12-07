use crate::Benchmark;
use crate::benchmark::NOT_SUPPORTED_ERROR;
use crate::keyprovider::{IntegerKeyProvider, KeyProvider, StringKeyProvider};
use crate::value::BenchValue;
use crate::valueprovider::{Columns, ValueStream};
use crate::vectorfilter::FilterColumnType;
use crate::{BatchOperation, Index, KeyType, Scan, VectorQuerySpec};
use anyhow::{Result, bail};
use std::future::Future;
use std::time::Duration;

/// Shortest sleep between two readiness checks on an index.
const INDEX_POLL_MIN: Duration = Duration::from_millis(10);

/// Longest sleep between two readiness checks on an index.
const INDEX_POLL_MAX: Duration = Duration::from_millis(25);

/// How long to sleep before re-checking whether an index is ready, given how
/// long the caller has already been waiting.
///
/// A readiness poll quantises what it measures: the index becomes ready at some
/// instant and the caller notices at its next check, up to one interval later.
/// Where the wait is part of a timed build, that interval lands in the reported
/// number. A fixed interval is wrong at both ends — coarse enough for an
/// hour-long materialisation, it rounds a 50ms build up to half a second; fine
/// enough for the 50ms build, it hammers the engine with status queries for the
/// whole hour.
///
/// Sleeping a tenth of the time already waited keeps the overshoot under ~10%
/// of the true figure. The floor stops a fresh wait from spinning, and the cap
/// means a long one is still noticed within a quarter of a second, so the
/// reported time is never more than `max(10ms, min(10%, 25ms))` late. The cap is
/// low because a build whose call blocks (MongoDB) reports its time with no poll
/// at all, and 40 status checks a second is cheap.
pub(crate) fn index_poll_interval(waited: Duration) -> Duration {
	(waited / 10).clamp(INDEX_POLL_MIN, INDEX_POLL_MAX)
}

/// One hit returned by a KNN query, in whatever key shape the run is using.
///
/// Recall is scored by identity, so adapters return the row's key rather than a
/// count. Ground truth stores benchmark sample indices, which
/// [`crate::keyprovider::KeyProvider`] maps into this same shape for comparison
/// — that keeps the cached answer key reusable across key types instead of
/// baking one engine's identifier format into it.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum KnnKey {
	/// Numeric primary key.
	Integer(u32),
	/// String or UUID primary key, as the engine rendered it.
	Text(String),
}

impl KnnKey {
	/// Read a hit key out of a materialised row's `id` field, for adapters
	/// whose KNN projection goes through the usual row decoding.
	pub(crate) fn from_id_field(row: &BenchValue) -> Result<Self> {
		match row.get_field("id") {
			Some(BenchValue::Int(i)) => Ok(KnnKey::Integer(*i as u32)),
			Some(BenchValue::UInt(u)) => Ok(KnnKey::Integer(*u as u32)),
			Some(BenchValue::String(s)) => Ok(KnnKey::Text(s.clone())),
			Some(BenchValue::Uuid(u)) => Ok(KnnKey::Text(u.to_string())),
			other => bail!("knn hit has an unusable id field: {other:?}"),
		}
	}
}

/// Indicates whether a scan is running with or without an index
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScanContext {
	/// Scan is running without an index (baseline measurement)
	WithoutIndex,
	/// Scan is running with an index
	WithIndex,
}

/// A trait for a database benchmark implementation
/// setting up a database, and creating clients.
pub(crate) trait BenchmarkEngine<C>: Sized
where
	C: BenchmarkClient + Send,
{
	/// Initiates a new datastore benchmarking engine
	async fn setup(kt: KeyType, columns: Columns, endpoint: &Benchmark) -> Result<Self>;
	/// Creates a new client for this benchmarking engine
	async fn create_client(&self) -> Result<C>;
	/// The number of seconds to wait before connecting
	fn wait_timeout(&self) -> Option<Duration> {
		Some(Duration::from_secs(5))
	}
}

/// A trait for a database benchmark implementation for
/// running benchmark tests for a client or connection.
pub(crate) trait BenchmarkClient: Sync + Send + 'static {
	/// Row payload returned by single-row reads. Backends may use a native
	/// driver row type that converts [`Into<BenchValue>`] for round-trip
	/// fidelity at the boundary; for backends that already produce
	/// [`BenchValue`] internally, set this to [`BenchValue`] directly.
	type ReadRow: Send + Into<BenchValue>;

	/// Initialise the store at startup
	async fn startup(&self) -> Result<()> {
		Ok(())
	}

	/// Close the store at shutdown. With `keep_data` the on-disk dataset is
	/// left in place for a later query run; otherwise it is removed.
	async fn shutdown(&self, _keep_data: bool) -> Result<()> {
		Ok(())
	}

	/// Compact the store for performance
	async fn compact(&self) -> Result<()> {
		Ok(())
	}

	/// Create a single entry with the current client
	fn create(
		&self,
		n: u32,
		val: BenchValue,
		kp: &mut KeyProvider,
	) -> impl Future<Output = Result<()>> + Send {
		async move {
			match kp {
				KeyProvider::OrderedInteger(p) => self.create_u32(p.key(n), val).await,
				KeyProvider::UnorderedInteger(p) => self.create_u32(p.key(n), val).await,
				KeyProvider::OrderedString(p) => self.create_string(p.key(n), val).await,
				KeyProvider::UnorderedString(p) => self.create_string(p.key(n), val).await,
			}
		}
	}

	/// Read a single entry with the current client
	fn read(
		&self,
		n: u32,
		kp: &mut KeyProvider,
	) -> impl Future<Output = Result<Self::ReadRow>> + Send {
		async move {
			match kp {
				KeyProvider::OrderedInteger(p) => self.read_u32(p.key(n)).await,
				KeyProvider::UnorderedInteger(p) => self.read_u32(p.key(n)).await,
				KeyProvider::OrderedString(p) => self.read_string(p.key(n)).await,
				KeyProvider::UnorderedString(p) => self.read_string(p.key(n)).await,
			}
		}
	}

	/// Update a single entry with the current client
	fn update(
		&self,
		n: u32,
		val: BenchValue,
		kp: &mut KeyProvider,
	) -> impl Future<Output = Result<()>> + Send {
		async move {
			match kp {
				KeyProvider::OrderedInteger(p) => self.update_u32(p.key(n), val).await,
				KeyProvider::UnorderedInteger(p) => self.update_u32(p.key(n), val).await,
				KeyProvider::OrderedString(p) => self.update_string(p.key(n), val).await,
				KeyProvider::UnorderedString(p) => self.update_string(p.key(n), val).await,
			}
		}
	}

	/// Delete a single entry with the current client
	fn delete(&self, n: u32, kp: &mut KeyProvider) -> impl Future<Output = Result<()>> + Send {
		async move {
			match kp {
				KeyProvider::OrderedInteger(p) => self.delete_u32(p.key(n)).await,
				KeyProvider::UnorderedInteger(p) => self.delete_u32(p.key(n)).await,
				KeyProvider::OrderedString(p) => self.delete_string(p.key(n)).await,
				KeyProvider::UnorderedString(p) => self.delete_string(p.key(n)).await,
			}
		}
	}

	/// Scan a range of entries with the current client
	fn scan(
		&self,
		scan: &Scan,
		kp: &KeyProvider,
		ctx: ScanContext,
	) -> impl Future<Output = Result<()>> + Send {
		async move {
			let result = match kp {
				KeyProvider::OrderedInteger(_) | KeyProvider::UnorderedInteger(_) => {
					self.scan_u32(scan, ctx).await?
				}
				KeyProvider::OrderedString(_) | KeyProvider::UnorderedString(_) => {
					self.scan_string(scan, ctx).await?
				}
			};
			if let Some(expect) = scan.expect {
				assert_eq!(
					expect, result,
					"Expected a length of {expect} but found {result} for {}",
					scan.name
				);
			}
			Ok(())
		}
	}

	/// Vector KNN scan: caller supplies the pre-fetched query vector. The
	/// timing harness wraps this call only — the read used to materialise
	/// the query lives in the holdout setup, not the timed window.
	fn scan_vector(
		&self,
		scan: &Scan,
		query: &[f32],
		kp: &KeyProvider,
		ctx: ScanContext,
	) -> impl Future<Output = Result<Vec<KnnKey>>> + Send {
		async move {
			let hits = match kp {
				KeyProvider::OrderedInteger(_) | KeyProvider::UnorderedInteger(_) => {
					self.scan_vector_u32(scan, query, ctx).await?
				}
				KeyProvider::OrderedString(_) | KeyProvider::UnorderedString(_) => {
					self.scan_vector_string(scan, query, ctx).await?
				}
			};
			if let Some(expect) = scan.expect {
				assert_eq!(
					expect,
					hits.len(),
					"Expected a length of {expect} but found {} for {}",
					hits.len(),
					scan.name
				);
			}
			Ok(hits)
		}
	}

	/// Create a single entry with a numeric id
	fn create_u32(&self, key: u32, val: BenchValue) -> impl Future<Output = Result<()>> + Send;

	/// Create a single entry with a string id
	fn create_string(
		&self,
		key: String,
		val: BenchValue,
	) -> impl Future<Output = Result<()>> + Send;

	/// Read a single entry with a numeric id
	fn read_u32(&self, key: u32) -> impl Future<Output = Result<Self::ReadRow>> + Send;

	/// Read a single entry with a string id
	fn read_string(&self, key: String) -> impl Future<Output = Result<Self::ReadRow>> + Send;

	/// Update a single entry with a numeric id
	fn update_u32(&self, key: u32, val: BenchValue) -> impl Future<Output = Result<()>> + Send;

	/// Update a single entry with a string id
	fn update_string(
		&self,
		key: String,
		val: BenchValue,
	) -> impl Future<Output = Result<()>> + Send;

	/// Delete a single entry with a numeric id
	fn delete_u32(&self, key: u32) -> impl Future<Output = Result<()>> + Send;

	/// Delete a single entry with a string id
	fn delete_string(&self, key: String) -> impl Future<Output = Result<()>> + Send;

	/// Scan a range of entries with numeric ids
	fn scan_u32(
		&self,
		_scan: &Scan,
		_ctx: ScanContext,
	) -> impl Future<Output = Result<usize>> + Send {
		async move { bail!(NOT_SUPPORTED_ERROR) }
	}

	/// Scan a range of entries with string ids
	fn scan_string(
		&self,
		_scan: &Scan,
		_ctx: ScanContext,
	) -> impl Future<Output = Result<usize>> + Send {
		async move { bail!(NOT_SUPPORTED_ERROR) }
	}

	/// Vector KNN scan with a numeric key, returning the hit keys best-first —
	/// engines override this for vector backends.
	fn scan_vector_u32(
		&self,
		_scan: &Scan,
		_query: &[f32],
		_ctx: ScanContext,
	) -> impl Future<Output = Result<Vec<KnnKey>>> + Send {
		async move { bail!(NOT_SUPPORTED_ERROR) }
	}

	/// Vector KNN scan with a string key, returning the hit keys best-first —
	/// engines override this for vector backends.
	fn scan_vector_string(
		&self,
		_scan: &Scan,
		_query: &[f32],
		_ctx: ScanContext,
	) -> impl Future<Output = Result<Vec<KnnKey>>> + Send {
		async move { bail!(NOT_SUPPORTED_ERROR) }
	}

	/// Build an index on specified fields
	fn build_index(&self, _spec: &Index, _name: &str) -> impl Future<Output = Result<()>> + Send {
		async { bail!(NOT_SUPPORTED_ERROR) }
	}

	/// Build a vector index (HNSW / DiskANN) using the algorithm parameters carried
	/// by `vq`. Engines without vector index support return `NOT_SUPPORTED_ERROR`.
	fn build_vector_index(
		&self,
		_spec: &Index,
		_vq: &VectorQuerySpec,
		_dim: usize,
		_name: &str,
	) -> impl Future<Output = Result<()>> + Send {
		async { bail!(NOT_SUPPORTED_ERROR) }
	}

	/// Drop an index by name
	fn drop_index(&self, _name: &str) -> impl Future<Output = Result<()>> + Send {
		async { bail!(NOT_SUPPORTED_ERROR) }
	}

	/// Index a filter column, for a vector scan with `filter_index = true`, in
	/// whatever form this engine's planner needs to answer a filtered KNN query
	/// from the index rather than by testing candidates one at a time.
	///
	/// `ty` is the column's scalar type, for engines that must declare it before
	/// the index is usable for that. Return once the index serves queries. The
	/// harness drops it with [`Self::drop_filter_index`] after the scan's legs.
	/// Engines that cannot index a filter column return `NOT_SUPPORTED_ERROR`,
	/// and the scan is reported as skipped rather than measured without it.
	fn build_filter_index(
		&self,
		_column: &str,
		_ty: FilterColumnType,
		_name: &str,
	) -> impl Future<Output = Result<()>> + Send {
		async { bail!(NOT_SUPPORTED_ERROR) }
	}

	/// Undo [`Self::build_filter_index`], leaving the table as later scans
	/// expect to find it.
	fn drop_filter_index(
		&self,
		_column: &str,
		_name: &str,
	) -> impl Future<Output = Result<()>> + Send {
		async { Ok(()) }
	}

	/// Whether this engine can run a vector scan configured as `vq` at all.
	///
	/// Asked once per scan, before the vector index is built, so a scan this
	/// engine cannot serve is skipped without paying for the build. The
	/// default declines engine-specific tuning — an `iterative_scan` variant —
	/// since running the engine's default under that variant's label would
	/// report a tuned number that was never tuned.
	///
	/// It may ask the server, since whether a setting exists can depend on the
	/// version running: the answer has to be a skip, not an error at the first
	/// leg that discards the whole benchmark.
	fn supports_vector_query(
		&self,
		vq: &VectorQuerySpec,
	) -> impl Future<Output = Result<bool>> + Send {
		let supported = vq.iterative_scan.is_none();
		async move { Ok(supported) }
	}

	/// Apply a scan's search-time parameters to this client, before its leg runs.
	///
	/// Engines whose search budget travels in the query itself read it from the
	/// spec and no-op here. Engines that hold it in session state apply it —
	/// and must do so on *every* client, since a setting made on the one client
	/// that built the index reaches only that session.
	///
	/// Called outside the timed window, once per client per swept value.
	fn prepare_vector_search(
		&self,
		_vq: &VectorQuerySpec,
	) -> impl Future<Output = Result<()>> + Send {
		async { Ok(()) }
	}

	/// Block until an index is fully queryable, not merely built.
	///
	/// Some engines report an index built while newly indexed rows still sit in
	/// a pending queue, or before the index structure itself has been
	/// materialised, and answer searches by scanning whatever they have not yet
	/// absorbed. Timing a scan in that state measures a brute-force scan wearing
	/// the index's name — the latency is wrong and, for KNN, the recall is a
	/// perfect 1.0 for the wrong reason. Engines that finish an index in the
	/// background override this to wait for it. The default is a no-op, which is
	/// right for an engine whose build call returns only once the index is
	/// complete.
	///
	/// The harness calls this **inside** the timed build, straight after the
	/// build call, so a build is reported as the time until the index serves at
	/// index speed. That is the only definition under which a synchronous build
	/// and a background one can share a column: timing the build call alone made
	/// a 1M-row SurrealDB HNSW index look 28× faster to build than pgvector's
	/// while it was the slower of the two. The harness calls it again, untimed,
	/// before each indexed leg, since a leg that writes can leave work behind.
	///
	/// `timeout` is what the caller has left of its budget: every wait is bounded
	/// by `--operation-timeout` rather than by a cap each adapter picks for
	/// itself. Sleep between checks with [`index_poll_interval`], so the time
	/// reported is not rounded up to a whole poll interval.
	fn await_index_queryable(
		&self,
		_name: &str,
		_timeout: Duration,
	) -> impl Future<Output = Result<()>> + Send {
		async { Ok(()) }
	}

	/// Perform a batch create operation
	fn batch_create(
		&self,
		n: u32,
		batch_op: &BatchOperation,
		kp: &mut KeyProvider,
		vp: &mut crate::valueprovider::ValueProvider,
	) -> impl Future<Output = Result<()>> + Send {
		async move {
			match kp {
				KeyProvider::OrderedInteger(p) => {
					let pairs_iter =
						generate_integer_key_values_iter(n, batch_op, p, vp, ValueStream::Create);
					self.batch_create_u32(pairs_iter).await
				}
				KeyProvider::UnorderedInteger(p) => {
					let pairs_iter =
						generate_integer_key_values_iter(n, batch_op, p, vp, ValueStream::Create);
					self.batch_create_u32(pairs_iter).await
				}
				KeyProvider::OrderedString(p) => {
					let pairs_iter =
						generate_string_key_values_iter(n, batch_op, p, vp, ValueStream::Create);
					self.batch_create_string(pairs_iter).await
				}
				KeyProvider::UnorderedString(p) => {
					let pairs_iter =
						generate_string_key_values_iter(n, batch_op, p, vp, ValueStream::Create);
					self.batch_create_string(pairs_iter).await
				}
			}
		}
	}

	/// Perform a batch read operation
	fn batch_read(
		&self,
		n: u32,
		batch_op: &BatchOperation,
		kp: &mut KeyProvider,
	) -> impl Future<Output = Result<()>> + Send {
		async move {
			match kp {
				KeyProvider::OrderedInteger(p) => {
					let keys_iter = generate_integer_keys_iter(n, batch_op, p);
					self.batch_read_u32(keys_iter).await
				}
				KeyProvider::UnorderedInteger(p) => {
					let keys_iter = generate_integer_keys_iter(n, batch_op, p);
					self.batch_read_u32(keys_iter).await
				}
				KeyProvider::OrderedString(p) => {
					let keys_iter = generate_string_keys_iter(n, batch_op, p);
					self.batch_read_string(keys_iter).await
				}
				KeyProvider::UnorderedString(p) => {
					let keys_iter = generate_string_keys_iter(n, batch_op, p);
					self.batch_read_string(keys_iter).await
				}
			}
		}
	}

	/// Perform a batch update operation
	fn batch_update(
		&self,
		n: u32,
		batch_op: &BatchOperation,
		kp: &mut KeyProvider,
		vp: &mut crate::valueprovider::ValueProvider,
	) -> impl Future<Output = Result<()>> + Send {
		async move {
			match kp {
				KeyProvider::OrderedInteger(p) => {
					let pairs_iter =
						generate_integer_key_values_iter(n, batch_op, p, vp, ValueStream::Update);
					self.batch_update_u32(pairs_iter).await
				}
				KeyProvider::UnorderedInteger(p) => {
					let pairs_iter =
						generate_integer_key_values_iter(n, batch_op, p, vp, ValueStream::Update);
					self.batch_update_u32(pairs_iter).await
				}
				KeyProvider::OrderedString(p) => {
					let pairs_iter =
						generate_string_key_values_iter(n, batch_op, p, vp, ValueStream::Update);
					self.batch_update_string(pairs_iter).await
				}
				KeyProvider::UnorderedString(p) => {
					let pairs_iter =
						generate_string_key_values_iter(n, batch_op, p, vp, ValueStream::Update);
					self.batch_update_string(pairs_iter).await
				}
			}
		}
	}

	/// Perform a batch delete operation
	fn batch_delete(
		&self,
		n: u32,
		batch_op: &BatchOperation,
		kp: &mut KeyProvider,
	) -> impl Future<Output = Result<()>> + Send {
		async move {
			match kp {
				KeyProvider::OrderedInteger(p) => {
					let keys_iter = generate_integer_keys_iter(n, batch_op, p);
					self.batch_delete_u32(keys_iter).await
				}
				KeyProvider::UnorderedInteger(p) => {
					let keys_iter = generate_integer_keys_iter(n, batch_op, p);
					self.batch_delete_u32(keys_iter).await
				}
				KeyProvider::OrderedString(p) => {
					let keys_iter = generate_string_keys_iter(n, batch_op, p);
					self.batch_delete_string(keys_iter).await
				}
				KeyProvider::UnorderedString(p) => {
					let keys_iter = generate_string_keys_iter(n, batch_op, p);
					self.batch_delete_string(keys_iter).await
				}
			}
		}
	}

	/// Perform a batch create operation with numeric keys
	fn batch_create_u32(
		&self,
		_key_value_pairs: impl Iterator<Item = (u32, BenchValue)> + Send,
	) -> impl Future<Output = Result<()>> + Send {
		async move { bail!(NOT_SUPPORTED_ERROR) }
	}

	/// Perform a batch create operation with string keys
	fn batch_create_string(
		&self,
		_key_value_pairs: impl Iterator<Item = (String, BenchValue)> + Send,
	) -> impl Future<Output = Result<()>> + Send {
		async move { bail!(NOT_SUPPORTED_ERROR) }
	}

	/// Perform a batch read operation with numeric keys
	fn batch_read_u32(
		&self,
		_keys: impl Iterator<Item = u32> + Send,
	) -> impl Future<Output = Result<()>> + Send {
		async move { bail!(NOT_SUPPORTED_ERROR) }
	}

	/// Perform a batch read operation with string keys
	fn batch_read_string(
		&self,
		_keys: impl Iterator<Item = String> + Send,
	) -> impl Future<Output = Result<()>> + Send {
		async move { bail!(NOT_SUPPORTED_ERROR) }
	}

	/// Perform a batch update operation with numeric keys
	fn batch_update_u32(
		&self,
		_key_value_pairs: impl Iterator<Item = (u32, BenchValue)> + Send,
	) -> impl Future<Output = Result<()>> + Send {
		async move { bail!(NOT_SUPPORTED_ERROR) }
	}

	/// Perform a batch update operation with string keys
	fn batch_update_string(
		&self,
		_key_value_pairs: impl Iterator<Item = (String, BenchValue)> + Send,
	) -> impl Future<Output = Result<()>> + Send {
		async move { bail!(NOT_SUPPORTED_ERROR) }
	}

	/// Perform a batch delete operation with numeric keys
	fn batch_delete_u32(
		&self,
		_keys: impl Iterator<Item = u32> + Send,
	) -> impl Future<Output = Result<()>> + Send {
		async move { bail!(NOT_SUPPORTED_ERROR) }
	}

	/// Perform a batch delete operation with string keys
	fn batch_delete_string(
		&self,
		_keys: impl Iterator<Item = String> + Send,
	) -> impl Future<Output = Result<()>> + Send {
		async move { bail!(NOT_SUPPORTED_ERROR) }
	}
}

/// Iterator for generating integer keys lazily
struct IntegerKeysIter<'a> {
	n: u32,
	batch_size: usize,
	current: usize,
	kp: &'a mut dyn IntegerKeyProvider,
}

impl<'a> Iterator for IntegerKeysIter<'a> {
	type Item = u32;

	fn next(&mut self) -> Option<Self::Item> {
		if self.current < self.batch_size {
			let sample_idx = self.n * self.batch_size as u32 + self.current as u32;
			let key = self.kp.key(sample_idx);
			self.current += 1;
			Some(key)
		} else {
			None
		}
	}

	fn size_hint(&self) -> (usize, Option<usize>) {
		let remaining = self.batch_size - self.current;
		(remaining, Some(remaining))
	}
}

impl<'a> ExactSizeIterator for IntegerKeysIter<'a> {}

/// Iterator for generating string keys lazily
struct StringKeysIter<'a> {
	n: u32,
	batch_size: usize,
	current: usize,
	kp: &'a mut dyn StringKeyProvider,
}

impl<'a> Iterator for StringKeysIter<'a> {
	type Item = String;

	fn next(&mut self) -> Option<Self::Item> {
		if self.current < self.batch_size {
			let sample_idx = self.n * self.batch_size as u32 + self.current as u32;
			let key = self.kp.key(sample_idx);
			self.current += 1;
			Some(key)
		} else {
			None
		}
	}

	fn size_hint(&self) -> (usize, Option<usize>) {
		let remaining = self.batch_size - self.current;
		(remaining, Some(remaining))
	}
}

impl<'a> ExactSizeIterator for StringKeysIter<'a> {}

/// Iterator for generating integer key-value pairs lazily
struct IntegerKeyValuesIter<'a> {
	n: u32,
	batch_size: usize,
	current: usize,
	kp: &'a mut dyn IntegerKeyProvider,
	vp: &'a mut crate::valueprovider::ValueProvider,
	/// Derivation stream for the payloads, so a seeded run reproduces batch
	/// content the same way single-row create and update do.
	stream: ValueStream,
}

impl<'a> Iterator for IntegerKeyValuesIter<'a> {
	type Item = (u32, BenchValue);

	fn next(&mut self) -> Option<Self::Item> {
		if self.current < self.batch_size {
			let sample_idx = self.n * self.batch_size as u32 + self.current as u32;
			let key = self.kp.key(sample_idx);
			let value = self.vp.generate_value_for(self.stream, sample_idx);
			self.current += 1;
			Some((key, value))
		} else {
			None
		}
	}

	fn size_hint(&self) -> (usize, Option<usize>) {
		let remaining = self.batch_size - self.current;
		(remaining, Some(remaining))
	}
}

impl<'a> ExactSizeIterator for IntegerKeyValuesIter<'a> {}

/// Iterator for generating string key-value pairs lazily
struct StringKeyValuesIter<'a> {
	n: u32,
	batch_size: usize,
	current: usize,
	kp: &'a mut dyn StringKeyProvider,
	vp: &'a mut crate::valueprovider::ValueProvider,
	/// Derivation stream for the payloads, so a seeded run reproduces batch
	/// content the same way single-row create and update do.
	stream: ValueStream,
}

impl<'a> Iterator for StringKeyValuesIter<'a> {
	type Item = (String, BenchValue);

	fn next(&mut self) -> Option<Self::Item> {
		if self.current < self.batch_size {
			let sample_idx = self.n * self.batch_size as u32 + self.current as u32;
			let key = self.kp.key(sample_idx);
			let value = self.vp.generate_value_for(self.stream, sample_idx);
			self.current += 1;
			Some((key, value))
		} else {
			None
		}
	}

	fn size_hint(&self) -> (usize, Option<usize>) {
		let remaining = self.batch_size - self.current;
		(remaining, Some(remaining))
	}
}

impl<'a> ExactSizeIterator for StringKeyValuesIter<'a> {}

/// Helper function to create an iterator for integer keys
fn generate_integer_keys_iter<'a>(
	n: u32,
	batch_op: &BatchOperation,
	kp: &'a mut dyn IntegerKeyProvider,
) -> IntegerKeysIter<'a> {
	IntegerKeysIter {
		n,
		batch_size: batch_op.batch_size,
		current: 0,
		kp,
	}
}

/// Helper function to create an iterator for string keys
fn generate_string_keys_iter<'a>(
	n: u32,
	batch_op: &BatchOperation,
	kp: &'a mut dyn StringKeyProvider,
) -> StringKeysIter<'a> {
	StringKeysIter {
		n,
		batch_size: batch_op.batch_size,
		current: 0,
		kp,
	}
}

/// Helper function to create an iterator for integer key-value pairs
fn generate_integer_key_values_iter<'a>(
	n: u32,
	batch_op: &BatchOperation,
	kp: &'a mut dyn IntegerKeyProvider,
	vp: &'a mut crate::valueprovider::ValueProvider,
	stream: ValueStream,
) -> IntegerKeyValuesIter<'a> {
	IntegerKeyValuesIter {
		n,
		batch_size: batch_op.batch_size,
		current: 0,
		kp,
		vp,
		stream,
	}
}

/// Helper function to create an iterator for string key-value pairs
fn generate_string_key_values_iter<'a>(
	n: u32,
	batch_op: &BatchOperation,
	kp: &'a mut dyn StringKeyProvider,
	vp: &'a mut crate::valueprovider::ValueProvider,
	stream: ValueStream,
) -> StringKeyValuesIter<'a> {
	StringKeyValuesIter {
		n,
		batch_size: batch_op.batch_size,
		current: 0,
		kp,
		vp,
		stream,
	}
}

#[cfg(test)]
mod test {
	use super::{INDEX_POLL_MAX, INDEX_POLL_MIN, index_poll_interval};
	use std::time::Duration;

	fn ms(v: u64) -> Duration {
		Duration::from_millis(v)
	}

	/// A fresh wait is polled finely but never in a busy loop.
	#[test]
	fn a_fresh_wait_polls_at_the_floor() {
		assert_eq!(index_poll_interval(Duration::ZERO), INDEX_POLL_MIN);
		assert_eq!(index_poll_interval(ms(50)), INDEX_POLL_MIN);
	}

	/// In the middle band the sleep tracks a tenth of the wait.
	#[test]
	fn the_sleep_scales_with_the_wait() {
		assert_eq!(index_poll_interval(ms(150)), ms(15));
		assert_eq!(index_poll_interval(ms(200)), ms(20));
	}

	/// An hour-long materialisation is still noticed within the cap.
	#[test]
	fn a_long_wait_is_capped() {
		assert_eq!(index_poll_interval(ms(3_600_000)), INDEX_POLL_MAX);
	}

	/// The property the design rests on: whenever the index becomes ready, the
	/// check that notices it lands at most `max(floor, min(10%, cap))` late.
	#[test]
	fn overshoot_stays_within_the_documented_bound() {
		for ready_at_ms in [1u64, 7, 35, 99, 180, 640, 1_500, 9_000, 60_000, 400_000] {
			let ready_at = ms(ready_at_ms);
			let mut t = Duration::ZERO;
			while t < ready_at {
				t += index_poll_interval(t);
			}
			let late = t - ready_at;
			let bound = (ready_at / 10).clamp(INDEX_POLL_MIN, INDEX_POLL_MAX);
			assert!(late <= bound, "ready at {ready_at:?}: noticed {late:?} late, bound {bound:?}");
		}
	}
}
