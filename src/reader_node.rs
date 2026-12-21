//! Stateless read-only query node backed by SlateDB `DbReader`.
//!
//! Any number of `ReaderNode` instances read the same SlateDB database on
//! object storage with zero write locks. Each reader scans `DB_PARTITION` in
//! `EAV` to cache `Schema` / `IdentMap` and refreshes that cache whenever new
//! transactions become visible.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Error, Result};
use slatedb::config::{DbReaderOptions, ObjectStoreCacheOptions};
use slatedb::object_store::ObjectStore;
use slatedb::{DbReader, DbReaderMode};
use tokio::runtime::Handle;
use tokio::sync::RwLock;
use triplox_client::node::QueryNode;
use triplox_client::transaction::TxKey;

use crate::config::RemoteStorageConfig;
use crate::db_value::DB;
use crate::error::TriploxError;
use crate::indexer::latest_tx_key_from_sdb;
use crate::schema::{load_schema_from_eav, IdentMap, Schema};
use crate::slate::{
    build_local_object_store, build_remote_object_store, default_range_stats_cache,
};

const DEFAULT_LOCAL_READER_POLL_INTERVAL: Duration = Duration::from_millis(20);
const DB_AS_OF_READER_TIMEOUT: Duration = Duration::MAX;

struct CachedSchema {
    at_tx_id: i64,
    schema: Schema,
}

/// Stateless read-only query node wrapping a single SlateDB `DbReader`.
pub struct ReaderNode {
    reader: Arc<DbReader>,
    range_stats: Arc<slatedb_estimates::RangeStats<DbReader>>,
    schema_cache: RwLock<CachedSchema>,
    poll_interval: Duration,
}

impl ReaderNode {
    /// Open a stateless `ReaderNode` against any SlateDB object store without acquiring
    /// a writer lease or write lock.
    pub async fn open(
        object_path: String,
        object_store: Arc<dyn ObjectStore>,
        options: DbReaderOptions,
    ) -> Result<Self> {
        let poll_interval = options.manifest_poll_interval;
        let reader = Arc::new(
            DbReader::open(
                object_path.clone(),
                object_store.clone(),
                DbReaderMode::ManagedCheckpoint,
                options,
            )
            .await?,
        );
        let range_stats = Arc::new(slatedb_estimates::RangeStats::new(
            reader.clone(),
            object_path,
            object_store,
            Some(default_range_stats_cache()),
            None,
        ));
        let latest_tx = latest_tx_key_from_sdb(reader.as_ref()).await?;
        let schema = load_schema_from_eav(reader.as_ref()).await?;
        Ok(Self {
            reader,
            range_stats,
            schema_cache: RwLock::new(CachedSchema {
                at_tx_id: latest_tx.tx_id,
                schema,
            }),
            poll_interval,
        })
    }

    /// Open a stateless `ReaderNode` reading a local filesystem database directory.
    pub async fn local_reader(storage_path: &Path) -> Result<Self> {
        let db_path = storage_path.join("db");
        let object_store = build_local_object_store(&db_path)?;
        let options = DbReaderOptions {
            manifest_poll_interval: DEFAULT_LOCAL_READER_POLL_INTERVAL,
            checkpoint_lifetime: Duration::from_secs(60),
            ..DbReaderOptions::default()
        };
        Self::open("triplox".to_string(), object_store, options).await
    }

    /// Open a stateless `ReaderNode` reading an S3-compatible remote database.
    pub async fn remote_reader(storage: &RemoteStorageConfig) -> Result<Self> {
        let object_store = build_remote_object_store(storage)?;
        let cache_path = storage.cache_path.join("reader-cache");
        std::fs::create_dir_all(&cache_path)?;
        let poll_interval = Duration::from_micros(storage.cdc_poll_interval_us.get());
        let checkpoint_lifetime = (poll_interval * 4).max(Duration::from_secs(60));
        let options = DbReaderOptions {
            manifest_poll_interval: poll_interval,
            checkpoint_lifetime,
            object_store_cache_options: ObjectStoreCacheOptions {
                root_folder: Some(cache_path),
                ..ObjectStoreCacheOptions::default()
            },
            ..DbReaderOptions::default()
        };
        Self::open("triplox".to_string(), object_store, options).await
    }

    async fn schema_for_tx(&self, visible_tx_id: i64) -> Result<Schema> {
        {
            let guard = self.schema_cache.read().await;
            if visible_tx_id <= guard.at_tx_id {
                return Ok(guard.schema.clone());
            }
        }
        let refreshed = load_schema_from_eav(self.reader.as_ref()).await?;
        let mut guard = self.schema_cache.write().await;
        if visible_tx_id > guard.at_tx_id {
            guard.at_tx_id = visible_tx_id;
            guard.schema = refreshed;
        }
        Ok(guard.schema.clone())
    }

    async fn ident_map_for_tx(&self, visible_tx_id: i64) -> Result<IdentMap> {
        Ok(self.schema_for_tx(visible_tx_id).await?.ident_map)
    }

    /// Load the latest `Schema` from the cached `DB_PARTITION` scan, refreshing
    /// when new transactions are visible in `DbReader`.
    pub async fn schema(&self) -> Result<Schema> {
        let latest = latest_tx_key_from_sdb(self.reader.as_ref()).await?;
        self.schema_for_tx(latest.tx_id).await
    }

    /// Wait until `DbReader` sees `tx_key`, then open a read-only `DB` pinned to `tx_key`.
    pub async fn db_as_of_with_timeout(
        &self,
        tx_key: TxKey,
        timeout: Duration,
    ) -> Result<DB<DbReader, DbReader>, Error> {
        let visible = tokio::time::timeout(timeout, async {
            loop {
                let latest = latest_tx_key_from_sdb(self.reader.as_ref()).await?;
                if latest.tx_id >= tx_key.tx_id {
                    return Ok::<_, Error>(latest);
                }
                tokio::time::sleep(self.poll_interval).await;
            }
        })
        .await
        .map_err(|_| TriploxError::TxIndexingTimeout {
            tx_id: tx_key.tx_id,
            timeout,
        })??;

        let ident_map = self.ident_map_for_tx(visible.tx_id).await?;
        Ok(DB::new(
            self.reader.clone(),
            ident_map,
            Handle::current(),
            tx_key,
            self.range_stats.clone(),
        ))
    }

    pub async fn close(self) -> Result<()> {
        self.reader.close().await.map_err(Error::from)
    }
}

impl QueryNode for ReaderNode {
    type DB = DB<DbReader, DbReader>;

    async fn db(&self) -> Result<Self::DB, Error> {
        let tx_key = latest_tx_key_from_sdb(self.reader.as_ref()).await?;
        let ident_map = self.ident_map_for_tx(tx_key.tx_id).await?;
        Ok(DB::new(
            self.reader.clone(),
            ident_map,
            Handle::current(),
            tx_key,
            self.range_stats.clone(),
        ))
    }

    async fn db_as_of(&self, tx_key: TxKey) -> Result<Self::DB, Error> {
        self.db_as_of_with_timeout(tx_key, DB_AS_OF_READER_TIMEOUT)
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::node::{Database, Node, SubmitNode};
    use crate::ops::{DataType, TxOp};
    use crate::schema::test_schema_tx;
    use crate::TransactionResult;
    use edn::kw;

    #[tokio::test(flavor = "multi_thread")]
    async fn test_stateless_reader_reads_writer_and_refreshes_schema() {
        let dir = tempfile::tempdir().unwrap();
        let writer = Node::local_node(dir.path()).await.unwrap();

        let schema_res = writer.execute_tx(test_schema_tx()).await.unwrap();
        assert!(matches!(schema_res, TransactionResult::TxCommitted(_)));

        let tx1 = match writer
            .execute_tx(vec![TxOp::put([
                (kw!(:email), "a@x".into()),
                (kw!(:name), "Alice".into()),
            ])])
            .await
            .unwrap()
        {
            TransactionResult::TxCommitted(k) => k,
            other => panic!("expected commit, got {other:?}"),
        };

        // Open two stateless ReaderNodes concurrently while the writer holds its lease.
        let reader1 = ReaderNode::local_reader(dir.path()).await.unwrap();
        let reader2 = ReaderNode::local_reader(dir.path()).await.unwrap();

        let db1 = reader1
            .db_as_of_with_timeout(tx1, Duration::from_secs(5))
            .await
            .unwrap();
        let rows = db1
            .query("{:find [?name] :where [[?e :email \"a@x\"] [?e :name ?name]]}")
            .await
            .unwrap();
        assert_eq!(rows, vec![vec![DataType::String("Alice".into())]]);

        // Writer adds a new schema attribute and updates Alice's name + nickname.
        let tx_schema2 = writer
            .execute_tx(vec![TxOp::put([
                (kw!(:db/ident), DataType::Keyword(kw!(:nickname))),
                (kw!(:db/valueType), DataType::Keyword(kw!(:db.type/string))),
                (
                    kw!(:db/cardinality),
                    DataType::Keyword(kw!(:db.cardinality/one)),
                ),
            ])])
            .await
            .unwrap();
        assert!(matches!(tx_schema2, TransactionResult::TxCommitted(_)));

        let tx2 = match writer
            .execute_tx(vec![TxOp::put([
                (
                    kw!(:db/id),
                    DataType::Vector(vec![
                        DataType::Keyword(kw!(:email)),
                        DataType::String("a@x".into()),
                    ]),
                ),
                (kw!(:name), "Alicia".into()),
                (kw!(:nickname), "Ali".into()),
            ])])
            .await
            .unwrap()
        {
            TransactionResult::TxCommitted(k) => k,
            other => panic!("expected commit, got {other:?}"),
        };

        // Reader refreshes its cached Schema via DB_PARTITION scan and sees the new attribute.
        let db2 = reader2
            .db_as_of_with_timeout(tx2, Duration::from_secs(5))
            .await
            .unwrap();
        let rows2 = db2
            .query("{:find [?name ?nick] :where [[?e :email \"a@x\"] [?e :name ?name] [?e :nickname ?nick]]}")
            .await
            .unwrap();
        assert_eq!(
            rows2,
            vec![vec![
                DataType::String("Alicia".into()),
                DataType::String("Ali".into()),
            ]]
        );

        // Historical as_of query on reader still sees "Alice" at tx1.
        let db_hist = reader2.db_as_of(tx1).await.unwrap();
        let rows_hist = db_hist
            .query("{:find [?name] :where [[?e :email \"a@x\"] [?e :name ?name]]}")
            .await
            .unwrap();
        assert_eq!(rows_hist, vec![vec![DataType::String("Alice".into())]]);

        // Future tx_id times out cleanly.
        let future = TxKey {
            tx_id: 9999,
            system_time: tx2.system_time,
        };
        let err = reader1
            .db_as_of_with_timeout(future, Duration::from_millis(50))
            .await
            .err()
            .expect("expected timeout");
        assert!(matches!(
            err.downcast_ref::<TriploxError>(),
            Some(TriploxError::TxIndexingTimeout { tx_id: 9999, .. })
        ));

        reader1.close().await.unwrap();
        reader2.close().await.unwrap();
        writer.close().await.unwrap();
    }
}
