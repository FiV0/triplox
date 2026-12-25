use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, bail, Result};
use dbsp::{utils::Tup2, ZWeight};
use edn::kw;
use futures::{stream, StreamExt, TryStreamExt};
use log::info;
use slatedb::object_store::ObjectStore;
use slatedb::{RowEntry, WalReader};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::codec::{self, Encode};
use crate::inc_query::{IncrementalQueryPlan, PatternPlan, PatternSlot};
use crate::incremental::worker::Batch;
use crate::incremental::{CdcBatch, EncodedTriple};
use crate::indexer::{aev_key_to_parts, ave_key_to_parts, eav_key_to_parts};
use crate::ops::{DataType, Datom, DatomOp};
use crate::partition::extract_counter;
use crate::schema::Schema;
use crate::slate::cdc::{datoms_from_cdc_batch, CdcCursor, CdcStream};
use crate::slate::DURABLE_SCAN_OPTIONS;
use crate::transaction::TxKey;
use crate::write_pipeline::PublishedBasis;

pub(crate) fn datoms_to_tuples<'a>(
    datoms: impl IntoIterator<Item = &'a Datom>,
    schema: &Schema,
) -> Result<Vec<Tup2<EncodedTriple, ZWeight>>> {
    // A batch can repeat a triple across transactions; the circuit's Z-set input consolidates it.
    datoms
        .into_iter()
        .map(|datom| {
            let (attribute, _) = schema
                .get_attribute(&datom.attribute)
                .ok_or_else(|| anyhow!("Unknown attribute: {}", datom.attribute))?;
            let weight: ZWeight = match datom.op {
                DatomOp::Assert => 1,
                DatomOp::Retract => -1,
            };
            Ok(Tup2(
                EncodedTriple {
                    entity: DataType::Long(datom.entity).encode(),
                    attribute,
                    value: datom.value.encode(),
                },
                weight,
            ))
        })
        .collect::<Result<Vec<_>>>()
}

/// Recover the `TxKey` of transaction `tx_eid` from its `:db/txInstant` datom.
pub(crate) fn tx_key_from_datoms<'a>(
    tx_eid: i64,
    datoms: impl IntoIterator<Item = &'a Datom>,
) -> Result<TxKey> {
    datoms
        .into_iter()
        .find_map(|datom| match &datom.value {
            DataType::Instant(instant)
                if datom.entity == tx_eid && datom.attribute == kw!(:db/txInstant) =>
            {
                Some(TxKey {
                    tx_id: extract_counter(tx_eid),
                    system_time: *instant,
                })
            }
            _ => None,
        })
        .ok_or_else(|| anyhow!("CDC transaction {tx_eid} missing :db/txInstant"))
}

/// Build one circuit batch from the datoms of a WAL file, each paired with its tx entity id.
fn batch_from_datoms(datoms: &[(i64, Datom)], schema: &Schema) -> Result<Batch> {
    let tx_ids = datoms
        .iter()
        .map(|(tx_eid, _)| extract_counter(*tx_eid))
        .collect();
    let &(last_tx_eid, _) = datoms
        .last()
        .ok_or_else(|| anyhow!("CDC batch has no datoms"))?;
    let tx_key = tx_key_from_datoms(last_tx_eid, datoms.iter().map(|(_, datom)| datom))?;
    Ok(Batch::new(
        tx_key,
        datoms_to_tuples(datoms.iter().map(|(_, datom)| datom), schema)?,
        tx_ids,
    ))
}

/// The id of the newest transaction in a WAL file. `None` if the file has no index entries.
fn last_tx_id(entries: &[RowEntry]) -> Result<Option<i64>> {
    entries
        .iter()
        .rev()
        .find(|entry| entry.key.first() == Some(&codec::EAV))
        .map(|entry| {
            let (_, _, _, tx_eid, _) = eav_key_to_parts(entry.key.clone())?;
            Ok(extract_counter(tx_eid))
        })
        .transpose()
}

pub(super) fn spawn_cdc_loop(
    object_path: String,
    object_store: Arc<dyn ObjectStore>,
    published: watch::Receiver<PublishedBasis>,
    batches: mpsc::UnboundedSender<CdcBatch>,
    cancel: CancellationToken,
    poll_interval: Duration,
) -> JoinHandle<Result<()>> {
    tokio::spawn(run_cdc_loop(
        object_path,
        object_store,
        published,
        batches,
        cancel,
        poll_interval,
    ))
}

async fn run_cdc_loop(
    object_path: String,
    object_store: Arc<dyn ObjectStore>,
    mut published: watch::Receiver<PublishedBasis>,
    batches: mpsc::UnboundedSender<CdcBatch>,
    cancel: CancellationToken,
    poll_interval: Duration,
) -> Result<()> {
    let wal_reader = WalReader::new(object_path, object_store);
    let mut stream = CdcStream::new(
        wal_reader,
        CdcCursor::default(),
        poll_interval,
        cancel.clone(),
    );

    while let Some(batch) = stream.next_batch().await? {
        let Some(last_tx_id) = last_tx_id(&batch.entries)? else {
            continue;
        };
        // A WAL file is readable before its transactions are published. Until then the schema can
        // lack attributes the file uses, and a query registered at the older basis would miss it.
        let schema = tokio::select! {
            _ = cancel.cancelled() => break,
            basis = published.wait_for(|basis| basis.latest_tx_key.tx_id >= last_tx_id) => match basis {
                Ok(basis) => Arc::clone(&basis.schema),
                Err(_) if cancel.is_cancelled() => break,
                Err(_) => bail!("Write pipeline stopped before publishing tx {last_tx_id}"),
            },
        };
        let datoms = datoms_from_cdc_batch(&batch.entries, &schema)?;
        if datoms.is_empty() {
            continue;
        }
        let batch = batch_from_datoms(&datoms, &schema)?;
        let (routed, ack) = oneshot::channel();
        let batch = CdcBatch {
            batch: Arc::new(batch),
            routed,
        };
        if batches.send(batch).is_err() {
            break;
        }
        // Shutdown joins this task before it stops the dispatcher, so the cancel also ends the wait.
        tokio::select! {
            _ = cancel.cancelled() => break,
            ack = ack => if ack.is_err() {
                // A dropped service cancels first; otherwise the dispatcher died unexpectedly.
                if cancel.is_cancelled() { break }
                bail!("Incremental query dispatcher stopped before routing a CDC batch");
            },
        }
    }

    info!("Incremental query CDC stream exited normally");
    Ok(())
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) struct InitialScan {
    attribute: i64,
    entity: Option<Vec<u8>>,
    value: Option<Vec<u8>>,
}

impl InitialScan {
    fn from_pattern(pattern: &PatternPlan) -> Self {
        let constant = |slot: &PatternSlot| match slot {
            PatternSlot::Constant(value) => Some(value.clone()),
            PatternSlot::Variable(_) => None,
        };
        Self {
            attribute: pattern.attribute,
            entity: constant(&pattern.entity),
            value: constant(&pattern.value),
        }
    }

    fn covers(&self, other: &Self) -> bool {
        self.attribute == other.attribute
            && self
                .entity
                .as_ref()
                .is_none_or(|e| other.entity.as_ref() == Some(e))
            && self
                .value
                .as_ref()
                .is_none_or(|v| other.value.as_ref() == Some(v))
    }

    fn index(&self) -> u8 {
        if self.entity.is_none() && self.value.is_some() {
            codec::AVE
        } else {
            codec::AEV
        }
    }

    fn prefix(&self) -> Vec<u8> {
        let mut prefix = vec![self.index()];
        codec::encode_entid(self.attribute, &mut prefix);
        if let Some(entity) = &self.entity {
            prefix.extend_from_slice(entity);
        }
        if let Some(value) = &self.value {
            prefix.extend_from_slice(value);
        }
        prefix
    }
}

pub(crate) fn initial_scans(plan: &IncrementalQueryPlan) -> Vec<InitialScan> {
    let mut scans = plan
        .leaf_patterns()
        .into_iter()
        .map(InitialScan::from_pattern)
        .collect::<Vec<_>>();
    scans.sort();
    scans.dedup();
    scans
        .iter()
        .filter(|scan| {
            !scans
                .iter()
                .any(|other| other != *scan && other.covers(scan))
        })
        .cloned()
        .collect()
}

fn keep_latest(
    latest_by_triple: &mut HashMap<EncodedTriple, (i64, u8)>,
    triple: EncodedTriple,
    tx_eid: i64,
    op: u8,
) {
    let should_replace = latest_by_triple
        .get(&triple)
        .is_none_or(|(latest_tx_eid, _)| tx_eid >= *latest_tx_eid);
    if should_replace {
        latest_by_triple.insert(triple, (tx_eid, op));
    }
}

async fn scan_latest_triples<D>(
    db: &D,
    scan: &InitialScan,
    as_of_tx_eid: i64,
) -> Result<HashMap<EncodedTriple, (i64, u8)>>
where
    D: slatedb::DbReadOps + Sync,
{
    let index = scan.index();
    let mut iter = db
        .scan_prefix_with_options(scan.prefix(), .., &DURABLE_SCAN_OPTIONS)
        .await?;

    let mut latest_by_triple = HashMap::new();
    while let Some(kv) = iter.next().await? {
        let (attribute, entity, value, tx_eid, op) = match index {
            codec::AEV => aev_key_to_parts(kv.key)?,
            codec::AVE => {
                let (attribute, value, entity, tx_eid, op) = ave_key_to_parts(kv.key)?;
                (attribute, entity, value, tx_eid, op)
            }
            other => unreachable!("initial scans use AEV or AVE, got index {other}"),
        };
        if tx_eid > as_of_tx_eid {
            continue;
        }

        let entity = match entity {
            DataType::Long(entity) => DataType::Long(entity).encode(),
            other => {
                return Err(anyhow!(
                    "Expected Long entity in index key, got {:?}",
                    other
                ))
            }
        };
        match op {
            codec::ADD | codec::RETRACT => {}
            other => return Err(anyhow!("Unknown op byte: {}", other)),
        }

        let triple = EncodedTriple {
            entity,
            attribute,
            value: value.encode(),
        };
        keep_latest(&mut latest_by_triple, triple, tx_eid, op);
    }
    Ok(latest_by_triple)
}

/// Upper bound on prefix scans in flight while priming a subscription.
const MAX_CONCURRENT_INITIAL_SCANS: usize = 8;

pub(crate) async fn scan_current_triples<D>(
    db: &D,
    scans: &[InitialScan],
    as_of_tx_eid: i64,
) -> Result<Vec<Tup2<EncodedTriple, ZWeight>>>
where
    D: slatedb::DbReadOps + Sync,
{
    // Owned scans keep the stream future Send.
    let latest_by_triple = stream::iter(scans.to_vec())
        .map(|scan| async move { scan_latest_triples(db, &scan, as_of_tx_eid).await })
        .buffer_unordered(MAX_CONCURRENT_INITIAL_SCANS)
        // Overlapping scans contribute each live triple only once.
        .try_fold(
            HashMap::new(),
            |mut latest_by_triple, scan_latest| async move {
                for (triple, (tx_eid, op)) in scan_latest {
                    keep_latest(&mut latest_by_triple, triple, tx_eid, op);
                }
                Ok(latest_by_triple)
            },
        )
        .await?;

    Ok(latest_by_triple
        .into_iter()
        .filter_map(|(triple, (_tx_eid, op))| (op == codec::ADD).then_some(Tup2(triple, 1)))
        .collect())
}

#[cfg(test)]
pub(crate) mod test_support {
    use std::sync::Arc;

    use tokio::sync::watch;

    use crate::inc_query::test_support::test_schema;
    use crate::metadata::PartitionMap;
    use crate::ops::Datom;
    use crate::schema::Schema;
    use crate::transaction::TxKey;
    use crate::write_pipeline::PublishedBasis;

    pub(crate) fn published_at(basis: TxKey, schema: Schema) -> watch::Sender<PublishedBasis> {
        let (tx, _) = watch::channel(PublishedBasis {
            latest_tx_key: basis,
            schema: Arc::new(schema),
            partition_map: PartitionMap::new(),
        });
        tx
    }

    pub(crate) fn test_published(basis: TxKey) -> watch::Sender<PublishedBasis> {
        published_at(basis, test_schema())
    }

    // Writes the index entries of `datoms` as transaction entity `tx_eid` of the test schema.
    pub(crate) async fn write_scan_datoms(db: &slatedb::Db, tx_eid: i64, datoms: &[Datom]) {
        let mut batch = slatedb::WriteBatch::new();
        crate::indexer::write_index_entries(&mut batch, datoms, &test_schema(), tx_eid).unwrap();
        db.write(batch)
            .await
            .unwrap()
            .await_durable()
            .await
            .unwrap();
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use edn::kw;
    use tokio_util::sync::CancellationToken;

    use super::test_support::write_scan_datoms;
    use super::*;
    use crate::clock::{st_from_unix_epoch, Instant};
    use crate::inc_query::test_support::{query_plan, test_schema, AGE_ATTR_ID, NAME_ATTR_ID};
    use crate::partition::tx_eid_from_tx_id;
    use crate::schema::{Attribute, SchemaUpdate, ValueType};

    fn scan_datom(entity: i64, attribute: edn::Keyword, value: DataType, op: DatomOp) -> Datom {
        Datom {
            entity,
            attribute,
            value,
            op,
        }
    }

    #[tokio::test]
    async fn initial_scans_follow_history_at_each_basis() {
        let slate = crate::slate::in_memory_slate().await;
        let name = |entity, value: &str, op| scan_datom(entity, kw!(:name), value.into(), op);
        write_scan_datoms(
            &slate.db,
            1,
            &[
                name(42, "Alice", DatomOp::Assert),
                name(42, "Ada", DatomOp::Assert),
            ],
        )
        .await;
        write_scan_datoms(
            &slate.db,
            2,
            &[
                name(42, "Alice", DatomOp::Retract),
                name(43, "Alice", DatomOp::Assert),
            ],
        )
        .await;
        write_scan_datoms(&slate.db, 3, &[name(42, "Alice", DatomOp::Assert)]).await;
        write_scan_datoms(&slate.db, 4, &[name(42, "Alice", DatomOp::Retract)]).await;

        // Live :name triples expected at bases 0 through 4.
        for (query, by_basis) in [
            (
                r#"{:find [?n]
                    :where [[42 :name ?n]]}"#,
                [
                    vec![],
                    vec![(42, "Alice"), (42, "Ada")],
                    vec![(42, "Ada")],
                    vec![(42, "Alice"), (42, "Ada")],
                    vec![(42, "Ada")],
                ],
            ),
            (
                r#"{:find [?e]
                    :where [[?e :name "Alice"]]}"#,
                [
                    vec![],
                    vec![(42, "Alice")],
                    vec![(43, "Alice")],
                    vec![(42, "Alice"), (43, "Alice")],
                    vec![(43, "Alice")],
                ],
            ),
            (
                r#"{:find [?age]
                    :where [[42 :name "Alice"]
                            [42 :age ?age]]}"#,
                [
                    vec![],
                    vec![(42, "Alice")],
                    vec![],
                    vec![(42, "Alice")],
                    vec![],
                ],
            ),
            (
                r#"{:find [?e ?v]
                    :where [[?e :name "Alice"]
                            [42 :name ?v]]}"#,
                [
                    vec![],
                    vec![(42, "Alice"), (42, "Ada")],
                    vec![(42, "Ada"), (43, "Alice")],
                    vec![(42, "Alice"), (42, "Ada"), (43, "Alice")],
                    vec![(42, "Ada"), (43, "Alice")],
                ],
            ),
        ] {
            let plan = query_plan(query);
            for (basis, live) in by_basis.into_iter().enumerate() {
                let mut actual =
                    scan_current_triples(slate.db.as_ref(), &initial_scans(&plan), basis as i64)
                        .await
                        .unwrap();
                actual.sort();
                let live = live
                    .into_iter()
                    .map(|(entity, value)| name(entity, value, DatomOp::Assert))
                    .collect::<Vec<_>>();
                let mut expected = datoms_to_tuples(&live, &test_schema()).unwrap();
                expected.sort();
                assert_eq!(actual, expected, "query {query}, basis {basis}");
            }
        }
        slate.db.close().await.unwrap();
    }

    #[test]
    fn initial_scans_pick_index_prefixes() {
        fn prefix(index: u8, attribute: i64, parts: &[DataType]) -> Vec<u8> {
            let mut prefix = vec![index];
            codec::encode_entid(attribute, &mut prefix);
            for part in parts {
                prefix.extend(part.encode());
            }
            prefix
        }

        for (label, query, expected) in [
            (
                "attribute",
                r#"{:find [?e]
                    :where [[?e :name _]]}"#,
                vec![prefix(codec::AEV, NAME_ATTR_ID, &[])],
            ),
            (
                "entity",
                r#"{:find [?v]
                    :where [[42 :name ?v]]}"#,
                vec![prefix(codec::AEV, NAME_ATTR_ID, &[DataType::Long(42)])],
            ),
            (
                "value",
                r#"{:find [?e]
                    :where [[?e :name "Alice"]]}"#,
                vec![prefix(codec::AVE, NAME_ATTR_ID, &["Alice".into()])],
            ),
            (
                "full triple and age",
                r#"{:find [?age]
                    :where [[42 :name "Alice"]
                            [42 :age ?age]]}"#,
                vec![
                    prefix(
                        codec::AEV,
                        NAME_ATTR_ID,
                        &[DataType::Long(42), "Alice".into()],
                    ),
                    prefix(codec::AEV, AGE_ATTR_ID, &[DataType::Long(42)]),
                ],
            ),
        ] {
            let prefixes = initial_scans(&query_plan(query))
                .iter()
                .map(InitialScan::prefix)
                .collect::<Vec<_>>();
            assert_eq!(prefixes, expected, "{label}");
        }
    }

    #[test]
    fn initial_scans_normalize_nested_patterns() {
        let plan = query_plan(
            r#"{:find [?e]
                :where [[?e :name _]
                        (or [?e :name "Alice"] [?e :name "Bob"])
                        (not [42 :name "Alice"])
                        (not [?e :age 30])]}"#,
        );
        let scans = initial_scans(&plan);
        assert_eq!(
            scans,
            vec![
                InitialScan {
                    attribute: NAME_ATTR_ID,
                    entity: None,
                    value: None
                },
                InitialScan {
                    attribute: AGE_ATTR_ID,
                    entity: None,
                    value: Some(DataType::Long(30).encode())
                },
            ]
        );

        let plan = query_plan(
            r#"{:find [?e ?v]
                :where [[?e :name "Alice"]
                        [42 :name ?v]
                        [42 :name "Alice"]
                        [43 :name "Alice"]
                        (not [?e :name "Alice"])]}"#,
        );
        let scans = initial_scans(&plan);
        assert_eq!(scans.len(), 2);
        assert!(!scans[0].covers(&scans[1]));
        assert!(!scans[1].covers(&scans[0]));
    }

    #[tokio::test]
    async fn cdc_loop_exits_ok_when_cancelled() {
        let slate = crate::slate::in_memory_slate().await;
        let published = test_support::test_published(*crate::bootstrap::BOOTSTRAP_TX_KEY);
        let (batches, _receiver) = mpsc::unbounded_channel();
        let cancel = CancellationToken::new();
        cancel.cancel();

        let result = run_cdc_loop(
            slate.object_path,
            slate.object_store,
            published.subscribe(),
            batches,
            cancel,
            Duration::from_micros(250),
        )
        .await;

        assert!(result.is_ok());
    }

    fn tx_instant(tx_id: i64, instant: Instant) -> Datom {
        Datom {
            entity: tx_eid_from_tx_id(tx_id),
            attribute: kw!(:db/txInstant),
            value: DataType::Instant(instant),
            op: DatomOp::Assert,
        }
    }

    // Writes `datoms` as transaction 1 in a flushed WAL file.
    async fn flush_first_tx(
        slate: &crate::slate::SlateComponents,
        datoms: &[Datom],
        schema: &Schema,
    ) {
        let mut batch = slatedb::WriteBatch::new();
        crate::indexer::write_index_entries(&mut batch, datoms, schema, tx_eid_from_tx_id(1))
            .unwrap();
        slate.db.write(batch).await.unwrap();
        slate
            .db
            .flush_with_options(slatedb::config::FlushOptions {
                flush_type: slatedb::config::FlushType::Wal,
            })
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn cdc_loop_waits_until_batch_is_published() {
        const NEW_ATTR_ID: i64 = 1000;
        let slate = crate::slate::in_memory_slate().await;
        let old_schema = crate::schema::bootstrap_schema();
        let mut new_schema = old_schema.clone();
        new_schema.apply_schema_update(SchemaUpdate {
            idents: vec![(NEW_ATTR_ID, kw!(:name))],
            attributes: vec![(
                NEW_ATTR_ID,
                Attribute {
                    value_type: ValueType::String,
                    multival: false,
                    unique: None,
                },
            )],
        });
        let instant = st_from_unix_epoch(123);
        let datoms = [
            scan_datom(42, kw!(:name), "Alice".into(), DatomOp::Assert),
            tx_instant(1, instant),
        ];
        flush_first_tx(&slate, &datoms, &new_schema).await;

        // The WAL file is readable, but the published basis and schema are still behind it.
        let published = test_support::published_at(*crate::bootstrap::BOOTSTRAP_TX_KEY, old_schema);
        let (batches, mut receiver) = mpsc::unbounded_channel();
        let cancel = CancellationToken::new();
        let cdc = tokio::spawn(run_cdc_loop(
            slate.object_path,
            slate.object_store,
            published.subscribe(),
            batches,
            cancel.clone(),
            Duration::from_micros(250),
        ));
        let early = tokio::time::timeout(Duration::from_millis(100), receiver.recv()).await;
        assert!(early.is_err(), "CDC stopped or routed an unpublished batch");

        let tx_key = TxKey {
            tx_id: 1,
            system_time: instant,
        };
        published.send_modify(|basis| {
            basis.latest_tx_key = tx_key;
            basis.schema = Arc::new(new_schema);
        });
        let CdcBatch { batch, routed } =
            tokio::time::timeout(Duration::from_secs(5), receiver.recv())
                .await
                .unwrap()
                .unwrap();
        assert_eq!(batch.tx_key, tx_key);
        assert!(batch
            .triples()
            .iter()
            .any(|triple| triple.0.attribute == NEW_ATTR_ID));

        routed.send(()).unwrap();
        cancel.cancel();
        tokio::time::timeout(Duration::from_secs(5), cdc)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn cdc_loop_cancel_ends_wait_for_published_basis() {
        let slate = crate::slate::in_memory_slate().await;
        let schema = crate::schema::bootstrap_schema();
        flush_first_tx(&slate, &[tx_instant(1, st_from_unix_epoch(123))], &schema).await;
        // Transaction 1 is never published, as after a storage failure.
        let published = test_support::published_at(*crate::bootstrap::BOOTSTRAP_TX_KEY, schema);
        let (batches, mut receiver) = mpsc::unbounded_channel();
        let cancel = CancellationToken::new();
        let cdc = tokio::spawn(run_cdc_loop(
            slate.object_path,
            slate.object_store,
            published.subscribe(),
            batches,
            cancel.clone(),
            Duration::from_micros(250),
        ));
        let early = tokio::time::timeout(Duration::from_millis(100), receiver.recv()).await;
        assert!(early.is_err(), "CDC stopped or routed an unpublished batch");

        cancel.cancel();
        tokio::time::timeout(Duration::from_secs(5), cdc)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn cdc_loop_cancel_ends_wait_for_routing_ack() {
        let slate = crate::slate::in_memory_slate().await;
        let schema = crate::schema::bootstrap_schema();
        let instant = st_from_unix_epoch(123);
        flush_first_tx(&slate, &[tx_instant(1, instant)], &schema).await;
        let tx_key = TxKey {
            tx_id: 1,
            system_time: instant,
        };
        let published = test_support::published_at(tx_key, schema);
        let (batches, mut receiver) = mpsc::unbounded_channel();
        let cancel = CancellationToken::new();
        let cdc = tokio::spawn(run_cdc_loop(
            slate.object_path,
            slate.object_store,
            published.subscribe(),
            batches,
            cancel.clone(),
            Duration::from_micros(250),
        ));

        // The routing ack never comes, so only the cancel can end the loop.
        let CdcBatch { batch, routed } =
            tokio::time::timeout(Duration::from_secs(5), receiver.recv())
                .await
                .unwrap()
                .unwrap();
        assert_eq!(batch.tx_key.tx_id, 1);
        cancel.cancel();
        tokio::time::timeout(Duration::from_secs(5), cdc)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        drop(routed);
    }

    #[test]
    fn tx_key_from_datoms_extracts_transaction_key() {
        let instant = st_from_unix_epoch(123);
        // A real tx entity's id is `tx_eid_from_tx_id(tx_id)`, so `tx_id` is
        // recovered by masking the entity id rather than reading `db/txId`.
        let tx_eid = tx_eid_from_tx_id(42);
        let datoms = [
            Datom {
                entity: tx_eid,
                attribute: kw!(:db/txId),
                value: DataType::Long(42),
                op: DatomOp::Assert,
            },
            tx_instant(42, instant),
        ];

        let tx_key = tx_key_from_datoms(tx_eid, &datoms).unwrap();

        assert_eq!(
            tx_key,
            TxKey {
                tx_id: 42,
                system_time: instant,
            }
        );
    }

    #[test]
    fn batch_key_is_last_transaction() {
        let later = st_from_unix_epoch(456);
        let datoms = [
            tx_instant(42, st_from_unix_epoch(123)),
            tx_instant(43, later),
        ]
        .map(|datom| (datom.entity, datom));

        let batch = batch_from_datoms(&datoms, &crate::schema::bootstrap_schema()).unwrap();

        assert_eq!(batch.triples().len(), 2);
        assert_eq!(
            batch.tx_key,
            TxKey {
                tx_id: 43,
                system_time: later,
            }
        );
    }

    #[test]
    fn assert_datom_becomes_positive_encoded_triple() {
        let schema = test_schema();
        let datoms = [Datom {
            entity: 42,
            attribute: kw!(:name),
            value: DataType::String("Alice".to_string()),
            op: DatomOp::Assert,
        }];

        let tuples = datoms_to_tuples(&datoms, &schema).unwrap();

        assert_eq!(
            tuples,
            vec![Tup2(
                EncodedTriple {
                    entity: DataType::Long(42).encode(),
                    attribute: NAME_ATTR_ID,
                    value: DataType::String("Alice".to_string()).encode(),
                },
                1,
            )]
        );
    }

    #[test]
    fn retract_datom_becomes_negative_encoded_triple() {
        let schema = test_schema();
        let datoms = [Datom {
            entity: 42,
            attribute: kw!(:age),
            value: DataType::Long(30),
            op: DatomOp::Retract,
        }];

        let tuples = datoms_to_tuples(&datoms, &schema).unwrap();

        assert_eq!(
            tuples,
            vec![Tup2(
                EncodedTriple {
                    entity: DataType::Long(42).encode(),
                    attribute: AGE_ATTR_ID,
                    value: DataType::Long(30).encode(),
                },
                -1,
            )]
        );
    }

    #[test]
    fn unknown_attribute_errors() {
        let schema = test_schema();
        let datoms = [Datom {
            entity: 42,
            attribute: kw!(:unknown),
            value: DataType::Long(30),
            op: DatomOp::Assert,
        }];

        let err = datoms_to_tuples(&datoms, &schema).unwrap_err();
        assert!(err.to_string().contains("Unknown attribute: :unknown"));
    }
}
