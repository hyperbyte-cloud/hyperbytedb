//! InfluxDB v1 compatibility test suite.
//!
//! Uses the project's internal APIs directly (not HTTP) plus HTTP-level tests.

// Tests collect names into a Vec to assert on them; clearer than the
// iterator forms the lint would want, and not on any hot path.
#![allow(clippy::needless_collect)]
// Real chDB, TCP listeners or reqwest: not built under `cfg(madsim)`;
// simulation tests live in `madsim_*` test crates.
#![cfg(not(madsim))]

mod cluster_replication_tests;
mod combination_tests;
mod concurrent_tests;
mod cq_tests;
mod ddl_tests;
mod error_tests;
mod http_tests;
mod metadata_tests;
mod prepared_wal_tests;
mod query_tests;
mod write_tests;

use std::sync::Arc;

use async_trait::async_trait;
use hyperbytedb::adapters::chdb::native_adapter::ChdbNativeAdapter;
use hyperbytedb::adapters::chdb::query_adapter::ChdbQueryAdapter;
use hyperbytedb::adapters::chdb::session::SharedSession;
use hyperbytedb::adapters::http::router::QueryService;
use hyperbytedb::adapters::metadata::rocksdb_meta::RocksDbMetadata;
use hyperbytedb::adapters::wal::rocksdb_wal::RocksDbWal;
use hyperbytedb::application::continuous_query_service::ContinuousQueryService;
use hyperbytedb::application::flush_service::FlushServiceImpl;
use hyperbytedb::application::ingestion_service::IngestionServiceImpl;
use hyperbytedb::application::query_service::QueryServiceImpl;
use hyperbytedb::domain::point::Point;
use hyperbytedb::domain::query_result::QueryResponse;
use hyperbytedb::error::{ChainedError, HyperbytedbError};
use hyperbytedb::ports::ingestion::{IngestionPort, WritePayloadFormat};
use hyperbytedb::ports::metadata::MetadataPort;
use hyperbytedb::ports::points_sink::{PointsSinkPort, WriteAck};
use hyperbytedb::ports::query::QueryPort;
use hyperbytedb::ports::wal::WalPort;

/// Mock QueryPort that returns empty results. Used when chDB is not required
/// (metadata-only tests, DDL, error handling).
struct MockQueryPort;

#[async_trait]
impl QueryPort for MockQueryPort {
    async fn execute_sql_arrow(
        &self,
        _sql: &str,
    ) -> Result<hyperbytedb::ports::query::ArrowBatchStream, HyperbytedbError> {
        Ok(hyperbytedb::ports::query::empty_arrow_stream())
    }

    async fn execute_sql(&self, sql: &str) -> Result<String, HyperbytedbError> {
        if sql.contains("system.tables") {
            return Ok("1".to_string());
        }
        Ok(String::new())
    }
}

struct NoopPointsSink;

#[async_trait]
impl PointsSinkPort for NoopPointsSink {
    async fn write_points(
        &self,
        _db: &str,
        _rp: &str,
        _measurement: &str,
        _origins: &[u64],
        _ingest_seq_base: u64,
        points: &[Point],
    ) -> Result<WriteAck, HyperbytedbError> {
        Ok(WriteAck {
            min_time: 0,
            max_time: 0,
            row_count: points.len(),
        })
    }
}

/// Full test context with all services. Uses chDB for query execution.
pub struct TestContext {
    pub wal: Arc<dyn WalPort>,
    pub metadata: Arc<dyn MetadataPort>,
    pub query_port: Arc<dyn QueryPort>,
    pub query_service: Arc<QueryServiceImpl>,
    pub ingestion: IngestionServiceImpl,
    pub flush_service: Arc<FlushServiceImpl>,
    pub points_sink: Arc<dyn PointsSinkPort>,
    chdb: Option<SharedSession>,
    _tmpdir: tempfile::TempDir,
}

impl TestContext {
    /// What a restart does to the points sink: a new one over the same chDB
    /// data, knowing nothing this process wrote.
    pub fn restart_points_sink(&mut self) {
        let shared = self.chdb.clone().expect("a chDB context");
        self.points_sink = Arc::new(ChdbNativeAdapter::with_metadata(
            shared,
            Some(self.metadata.clone()),
        ));
        self.query_service = Arc::new(QueryServiceImpl::new(
            self.query_port.clone(),
            self.metadata.clone(),
            self.wal.clone(),
            30,
            self.points_sink.clone(),
        ));
        self.flush_service = Arc::new(FlushServiceImpl::new(
            self.wal.clone(),
            0,
            self.points_sink.clone(),
        ));
    }

    /// What a restart does to the WAL: close it, open it again, and build
    /// the services over it anew. The services first move to a scratch WAL,
    /// so that nothing holds the old one open.
    pub fn reopen_wal(&mut self) -> Result<(), HyperbytedbError> {
        let path = self._tmpdir.path().join("wal");
        let scratch = self._tmpdir.path().join("wal-scratch");
        std::fs::create_dir_all(&scratch)?;
        self.rebuild_over(Arc::new(RocksDbWal::open(scratch)?));
        self.rebuild_over(Arc::new(RocksDbWal::open(path)?));
        Ok(())
    }

    fn rebuild_over(&mut self, wal: Arc<RocksDbWal>) {
        self.wal = wal.clone();
        self.query_service = Arc::new(QueryServiceImpl::new(
            self.query_port.clone(),
            self.metadata.clone(),
            wal.clone(),
            30,
            self.points_sink.clone(),
        ));
        self.ingestion =
            IngestionServiceImpl::new(wal.clone(), self.metadata.clone(), 100_000, 10_000, 0);
        self.flush_service = Arc::new(FlushServiceImpl::new(wal, 0, self.points_sink.clone()));
    }
}

impl TestContext {
    /// Create a TestContext that uses chDB for queries.
    /// Fails if chDB is not available.
    pub fn new() -> Result<Self, HyperbytedbError> {
        let tmpdir = tempfile::tempdir()
            .map_err(|e| HyperbytedbError::Internal(ChainedError::from_error(e)))?;
        let root = tmpdir.path();

        let wal_path = root.join("wal");
        let meta_path = root.join("meta");
        let chdb_path = root.join("chdb");

        std::fs::create_dir_all(&wal_path)?;
        std::fs::create_dir_all(&meta_path)?;
        std::fs::create_dir_all(&chdb_path)?;

        let wal = Arc::new(RocksDbWal::open(wal_path)?);
        let metadata = Arc::new(RocksDbMetadata::open(meta_path)?);

        let shared = SharedSession::new_eager(chdb_path.to_str().unwrap(), 1)?;
        let query_port: Arc<dyn QueryPort> =
            Arc::new(ChdbQueryAdapter::from_shared(shared.clone(), 0));
        let points_sink: Arc<dyn PointsSinkPort> = Arc::new(ChdbNativeAdapter::with_metadata(
            shared.clone(),
            Some(metadata.clone()),
        ));

        let query_service = Arc::new(QueryServiceImpl::new(
            query_port.clone(),
            metadata.clone(),
            wal.clone(),
            30,
            points_sink.clone(),
        ));

        let ingestion =
            IngestionServiceImpl::new(wal.clone(), metadata.clone(), 100_000, 10_000, 0);

        let flush_service = Arc::new(FlushServiceImpl::new(wal.clone(), 0, points_sink.clone()));

        Ok(Self {
            wal,
            metadata,
            query_port,
            query_service,
            ingestion,
            flush_service,
            points_sink,
            chdb: Some(shared),
            _tmpdir: tmpdir,
        })
    }

    /// Create a TestContext that uses a mock QueryPort (no chDB required).
    /// Use for metadata, DDL, ingestion, and error tests.
    pub fn new_no_chdb() -> Result<Self, HyperbytedbError> {
        let tmpdir = tempfile::tempdir()
            .map_err(|e| HyperbytedbError::Internal(ChainedError::from_error(e)))?;
        let root = tmpdir.path();

        let wal_path = root.join("wal");
        let meta_path = root.join("meta");

        std::fs::create_dir_all(&wal_path)?;
        std::fs::create_dir_all(&meta_path)?;

        let wal = Arc::new(RocksDbWal::open(wal_path)?);
        let metadata = Arc::new(RocksDbMetadata::open(meta_path)?);

        let query_port: Arc<dyn QueryPort> = Arc::new(MockQueryPort);
        let points_sink: Arc<dyn PointsSinkPort> = Arc::new(NoopPointsSink);

        let query_service = Arc::new(QueryServiceImpl::new(
            query_port.clone(),
            metadata.clone(),
            wal.clone(),
            30,
            points_sink.clone(),
        ));

        let ingestion =
            IngestionServiceImpl::new(wal.clone(), metadata.clone(), 100_000, 10_000, 0);

        let flush_service = Arc::new(FlushServiceImpl::new(wal.clone(), 0, points_sink.clone()));

        Ok(Self {
            wal,
            metadata,
            query_port,
            query_service,
            ingestion,
            flush_service,
            points_sink,
            chdb: None,
            _tmpdir: tmpdir,
        })
    }

    pub async fn write_and_flush(
        &self,
        db: &str,
        line_protocol: &str,
    ) -> Result<(), HyperbytedbError> {
        self.ingestion
            .ingest(
                db,
                None,
                None,
                line_protocol.as_bytes(),
                WritePayloadFormat::LineProtocol,
            )
            .await?;
        self.flush_service.flush().await?;
        Ok(())
    }

    /// Execute an TimeseriesQL query and return the response.
    pub async fn query(&self, db: &str, q: &str) -> Result<QueryResponse, HyperbytedbError> {
        self.query_service
            .execute_query(db, q, None, None, None)
            .await
    }

    pub async fn query_with_rp(
        &self,
        db: &str,
        q: &str,
        rp: Option<&str>,
    ) -> Result<QueryResponse, HyperbytedbError> {
        self.query_service
            .execute_query(db, q, None, rp, None)
            .await
    }

    pub fn continuous_query_service(&self) -> ContinuousQueryService {
        let query: Arc<dyn hyperbytedb::ports::query::QueryService> = self.query_service.clone();
        ContinuousQueryService::new(self.metadata.clone(), query, None, 1)
    }
}
