//! End-to-end tempid resolution.
//!
//! Tempid resolution owns the outer problem of eliminating placeholders before
//! commit. Identity upsert resolution is one phase within that process; any
//! tempids that do not adopt existing entities are allocated afterward.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use anyhow::Result;

use crate::metadata::PartitionMap;
use crate::ops::{Datom, DatomOp, Entid};
use crate::partition::{dominant_partition, DB_PARTITION, DEFAULT_PARTITION, USER_PARTITION};
use crate::schema::{Schema, DB_IDENT};
use crate::tx::{self, DatomWithTempids, IdOrTempId};
use crate::upsert_resolution::{Generation, TempIdMap, UniqueLookup};

fn conflicting_upserts(conflicts: BTreeMap<String, BTreeSet<Entid>>) -> anyhow::Error {
    anyhow::anyhow!("Conflicting upserts: {:?}", conflicts)
}

fn resolve_temp_id_avs_from_map(
    tempid_avs: &[(String, UniqueLookup)],
    resolved: &HashMap<UniqueLookup, Entid>,
) -> Result<TempIdMap> {
    // A tempid may carry several identity assertions; collect every entid they
    // resolve to so that disagreement aborts instead of one binding silently
    // winning by iteration order.
    let mut candidates: BTreeMap<String, BTreeSet<Entid>> = BTreeMap::new();
    for (tempid, lookup) in tempid_avs {
        if let Some(&eid) = resolved.get(lookup) {
            candidates.entry(tempid.clone()).or_default().insert(eid);
        }
    }

    let mut temp_id_map = TempIdMap::new();
    let mut conflicts: BTreeMap<String, BTreeSet<Entid>> = BTreeMap::new();
    for (tempid, eids) in candidates {
        if eids.len() == 1 {
            temp_id_map.insert(tempid, eids.into_iter().next().unwrap());
        } else {
            conflicts.insert(tempid, eids);
        }
    }
    if !conflicts.is_empty() {
        return Err(conflicting_upserts(conflicts));
    }
    Ok(temp_id_map)
}

fn record_resolutions(
    resolved_tempids: &mut BTreeMap<String, Entid>,
    temp_id_map: TempIdMap,
) -> Result<()> {
    let mut conflicts: BTreeMap<String, BTreeSet<Entid>> = BTreeMap::new();
    for (tempid, entid) in temp_id_map {
        if let Some(previous) = resolved_tempids.insert(tempid.clone(), entid) {
            if previous != entid {
                conflicts
                    .entry(tempid)
                    .or_default()
                    .extend([previous, entid]);
            }
        }
    }

    if !conflicts.is_empty() {
        return Err(conflicting_upserts(conflicts));
    }
    Ok(())
}

/// Per-tempid partition decision, computed once from the input datoms.
///
/// Encodes the only inference rule we use: a tempid asserting `:db/ident` is
/// a schema entity and routes to `DB_PARTITION`; everything else routes to
/// `USER_PARTITION`. Allocators downstream consult this map and never look at
/// attribute content themselves.
type TempIdPartitions = HashMap<String, u32>;

fn infer_tempid_partitions(datoms: &[DatomWithTempids]) -> TempIdPartitions {
    let mut out: TempIdPartitions = HashMap::new();
    for d in datoms {
        if let IdOrTempId::TempId(t) = &d.entity {
            if d.op == DatomOp::Assert && d.attribute == DB_IDENT {
                // `:db/ident` always wins, regardless of ordering.
                out.insert(t.clone(), DB_PARTITION);
            } else {
                out.entry(t.clone()).or_insert(USER_PARTITION);
            }
        }
    }
    out
}

fn allocation_partitions(
    inferred: &TempIdPartitions,
    tempid_labels: &BTreeMap<String, usize>,
) -> Vec<u32> {
    let label_count = tempid_labels.values().copied().max().map_or(0, |n| n + 1);
    let mut partitions = vec![DEFAULT_PARTITION; label_count];
    for (tempid, &label) in tempid_labels {
        if let Some(&p) = inferred.get(tempid) {
            partitions[label] = dominant_partition(partitions[label], p);
        }
    }
    partitions
}

/// Resolve tempids using a caller-supplied unique-identity lookup function.
pub(crate) async fn resolve_tempids_with_lookup<F, Fut>(
    datoms: Vec<DatomWithTempids>,
    schema: &Schema,
    partition_map: &mut PartitionMap,
    mut lookup_unique: F,
) -> Result<Vec<Datom>>
where
    F: FnMut(&[UniqueLookup]) -> Fut,
    Fut: std::future::Future<Output = Result<HashMap<UniqueLookup, Entid>>>,
{
    let inferred = infer_tempid_partitions(&datoms);
    let (mut generation, inert_terms) = Generation::from(datoms, schema)?;
    let mut resolved_tempids = BTreeMap::new();

    while generation.can_evolve() {
        let tempid_avs = generation.temp_id_avs();
        let lookups: Vec<UniqueLookup> = tempid_avs.iter().map(|(_, l)| l.clone()).collect();
        let resolved = lookup_unique(&lookups).await?;
        let temp_id_map = resolve_temp_id_avs_from_map(&tempid_avs, &resolved)?;
        record_resolutions(&mut resolved_tempids, temp_id_map.clone())?;
        generation = generation.evolve_one_step(&temp_id_map, &resolved_tempids)?;
    }

    generation.allocate_unresolved_upserts();
    let tempid_labels = generation.temp_ids_in_allocations(schema)?;
    let partitions = allocation_partitions(&inferred, &tempid_labels);

    let mut allocated_tempids = HashMap::new();
    let mut label_entids = Vec::with_capacity(partitions.len());
    for partition in partitions {
        label_entids.push(partition_map.allocate_entid(partition));
    }
    for (tempid, label) in tempid_labels {
        allocated_tempids.insert(tempid, label_entids[label]);
    }

    let final_populations = generation.into_final_populations(&allocated_tempids)?;
    let mut datoms = Vec::new();
    datoms.extend(final_populations.upserted);
    datoms.extend(final_populations.resolved);
    datoms.extend(final_populations.allocated);
    datoms.extend(inert_terms);
    Ok(datoms)
}

/// Resolve tempids by first attempting `:db.unique/identity` upserts, then
/// allocating any remaining tempid groups.
pub async fn resolve_tempids(
    datoms: Vec<DatomWithTempids>,
    schema: &Schema,
    db: &slatedb::Db,
    partition_map: &mut PartitionMap,
) -> Result<Vec<Datom>> {
    resolve_tempids_with_lookup(datoms, schema, partition_map, |lookups| {
        let owned = lookups.to_vec();
        async move { tx::batch_lookup_unique_eids(db, &owned).await }
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use edn::kw;
    use slatedb::WriteBatch;

    use crate::indexer::write_index_entries;
    use crate::ops::DataType;
    use crate::partition::{extract_counter, extract_partition};
    use crate::schema::{Attribute, Unique, ValueType, DB_IDENT};
    use crate::slate::{in_memory_slate, DEFAULT_WRITE_OPTIONS};
    use crate::tx::ValueWithTempIds;

    const NAME_ATTR: Entid = 100;
    const AGE_ATTR: Entid = 101;
    const FOLLOWS_ATTR: Entid = 102;
    const EMAIL_ATTR: Entid = 103;
    const SSN_ATTR: Entid = 104;

    fn tempid_test_schema() -> Schema {
        let mut schema = Schema::default();
        for (kw, eid, value_type, unique) in [
            (
                kw!(:db/ident),
                DB_IDENT,
                ValueType::Keyword,
                Some(Unique::Identity),
            ),
            (kw!(:name), NAME_ATTR, ValueType::String, None),
            (kw!(:age), AGE_ATTR, ValueType::Long, None),
            (kw!(:follows), FOLLOWS_ATTR, ValueType::Ref, None),
            (
                kw!(:email),
                EMAIL_ATTR,
                ValueType::String,
                Some(Unique::Identity),
            ),
            (
                kw!(:ssn),
                SSN_ATTR,
                ValueType::String,
                Some(Unique::Identity),
            ),
        ] {
            schema.ident_map.insert(kw.clone(), eid);
            schema.entid_map.insert(eid, kw);
            schema.insert_attribute(
                eid,
                Attribute {
                    value_type,
                    multival: false,
                    unique,
                },
            );
        }
        schema
    }

    async fn resolve(datoms: Vec<DatomWithTempids>) -> (Vec<Datom>, PartitionMap) {
        let slate = in_memory_slate().await;
        let schema = tempid_test_schema();
        let mut pm = PartitionMap::new();
        let resolved = resolve_tempids(datoms, &schema, &slate.db, &mut pm)
            .await
            .unwrap();
        (resolved, pm)
    }

    async fn seed_datom(db: &slatedb::Db, schema: &Schema, datom: Datom) {
        let mut batch = WriteBatch::new();
        write_index_entries(&mut batch, std::slice::from_ref(&datom), schema, 1).unwrap();
        db.write_with_options(batch, &DEFAULT_WRITE_OPTIONS)
            .await
            .unwrap();
    }

    async fn seed_ident(
        db: &slatedb::Db,
        schema: &Schema,
        entity: Entid,
        ident: edn::symbols::Keyword,
    ) {
        seed_datom(
            db,
            schema,
            Datom {
                entity,
                attribute: DB_IDENT,
                value: DataType::Keyword(ident),
                op: DatomOp::Assert,
            },
        )
        .await;
    }

    #[tokio::test]
    async fn test_resolve_same_tempid_same_entid() {
        let datoms = vec![
            DatomWithTempids {
                entity: IdOrTempId::TempId("t1".to_string()),
                attribute: NAME_ATTR,
                value: ValueWithTempIds::Data(DataType::String("alice".to_string())),
                op: DatomOp::Assert,
            },
            DatomWithTempids {
                entity: IdOrTempId::TempId("t1".to_string()),
                attribute: AGE_ATTR,
                value: ValueWithTempIds::Data(DataType::Long(30)),
                op: DatomOp::Assert,
            },
        ];
        let (resolved, _) = resolve(datoms).await;
        assert_eq!(resolved[0].entity, resolved[1].entity);
    }

    #[tokio::test]
    async fn test_resolve_different_tempids_different_entids() {
        let datoms = vec![
            DatomWithTempids {
                entity: IdOrTempId::TempId("t1".to_string()),
                attribute: NAME_ATTR,
                value: ValueWithTempIds::Data(DataType::String("alice".to_string())),
                op: DatomOp::Assert,
            },
            DatomWithTempids {
                entity: IdOrTempId::TempId("t2".to_string()),
                attribute: NAME_ATTR,
                value: ValueWithTempIds::Data(DataType::String("bob".to_string())),
                op: DatomOp::Assert,
            },
        ];
        let (resolved, _) = resolve(datoms).await;
        assert_ne!(resolved[0].entity, resolved[1].entity);
    }

    #[tokio::test]
    async fn test_conflicting_identity_upserts_on_single_tempid_errors() {
        let slate = in_memory_slate().await;
        let schema = tempid_test_schema();
        let mut pm = PartitionMap::new();
        seed_datom(
            slate.db.as_ref(),
            &schema,
            Datom {
                entity: 42,
                attribute: EMAIL_ATTR,
                value: DataType::String("a@x".to_string()),
                op: DatomOp::Assert,
            },
        )
        .await;
        seed_datom(
            slate.db.as_ref(),
            &schema,
            Datom {
                entity: 43,
                attribute: SSN_ATTR,
                value: DataType::String("123".to_string()),
                op: DatomOp::Assert,
            },
        )
        .await;
        let datoms = vec![
            DatomWithTempids {
                entity: IdOrTempId::TempId("t".to_string()),
                attribute: EMAIL_ATTR,
                value: ValueWithTempIds::Data(DataType::String("a@x".to_string())),
                op: DatomOp::Assert,
            },
            DatomWithTempids {
                entity: IdOrTempId::TempId("t".to_string()),
                attribute: SSN_ATTR,
                value: ValueWithTempIds::Data(DataType::String("123".to_string())),
                op: DatomOp::Assert,
            },
        ];

        let msg = resolve_tempids(datoms, &schema, &slate.db, &mut pm)
            .await
            .unwrap_err()
            .to_string();

        assert!(
            msg.contains("Conflicting upserts"),
            "expected 'Conflicting upserts', got: {}",
            msg
        );
        assert!(
            msg.contains("\"t\"") && msg.contains("42") && msg.contains("43"),
            "error should name the tempid and both candidate entids, got: {}",
            msg
        );
    }

    #[tokio::test]
    async fn test_multiple_identity_upserts_same_entity_succeeds() {
        let slate = in_memory_slate().await;
        let schema = tempid_test_schema();
        let mut pm = PartitionMap::new();
        seed_datom(
            slate.db.as_ref(),
            &schema,
            Datom {
                entity: 42,
                attribute: EMAIL_ATTR,
                value: DataType::String("a@x".to_string()),
                op: DatomOp::Assert,
            },
        )
        .await;
        seed_datom(
            slate.db.as_ref(),
            &schema,
            Datom {
                entity: 42,
                attribute: SSN_ATTR,
                value: DataType::String("123".to_string()),
                op: DatomOp::Assert,
            },
        )
        .await;
        let datoms = vec![
            DatomWithTempids {
                entity: IdOrTempId::TempId("t".to_string()),
                attribute: EMAIL_ATTR,
                value: ValueWithTempIds::Data(DataType::String("a@x".to_string())),
                op: DatomOp::Assert,
            },
            DatomWithTempids {
                entity: IdOrTempId::TempId("t".to_string()),
                attribute: SSN_ATTR,
                value: ValueWithTempIds::Data(DataType::String("123".to_string())),
                op: DatomOp::Assert,
            },
        ];

        let resolved = resolve_tempids(datoms, &schema, &slate.db, &mut pm)
            .await
            .unwrap();

        assert_eq!(resolved.len(), 2);
        assert!(resolved.iter().all(|d| d.entity == 42));
        assert!(
            pm.is_empty(),
            "upserted tempid should not allocate a new entid"
        );
    }

    #[tokio::test]
    async fn test_resolve_tempref_in_value() {
        let datoms = vec![
            DatomWithTempids {
                entity: IdOrTempId::TempId("alice".to_string()),
                attribute: NAME_ATTR,
                value: ValueWithTempIds::Data(DataType::String("alice".to_string())),
                op: DatomOp::Assert,
            },
            DatomWithTempids {
                entity: IdOrTempId::Id(999),
                attribute: FOLLOWS_ATTR,
                value: ValueWithTempIds::TempRef("alice".to_string()),
                op: DatomOp::Assert,
            },
        ];
        let (resolved, _) = resolve(datoms).await;
        let alice_eid = resolved
            .iter()
            .find(|d| d.attribute == NAME_ATTR)
            .unwrap()
            .entity;
        assert!(resolved
            .iter()
            .any(|d| d.attribute == FOLLOWS_ATTR && d.value == DataType::Long(alice_eid)));
    }

    #[tokio::test]
    async fn test_tempref_only_in_value_position_errors() {
        let slate = in_memory_slate().await;
        let schema = tempid_test_schema();
        let mut pm = PartitionMap::new();
        let datoms = vec![DatomWithTempids {
            entity: IdOrTempId::Id(999),
            attribute: FOLLOWS_ATTR,
            value: ValueWithTempIds::TempRef("alice".to_string()),
            op: DatomOp::Assert,
        }];

        let result = resolve_tempids(datoms, &schema, &slate.db, &mut pm).await;

        assert!(
            result.is_err(),
            "tempids that appear only in value position must not be allocated"
        );
    }

    #[tokio::test]
    async fn test_retract_tempid_entity_without_upsert_errors() {
        let slate = in_memory_slate().await;
        let schema = tempid_test_schema();
        let mut pm = PartitionMap::new();
        let datoms = vec![DatomWithTempids {
            entity: IdOrTempId::TempId("t".to_string()),
            attribute: NAME_ATTR,
            value: ValueWithTempIds::Data(DataType::String("old".to_string())),
            op: DatomOp::Retract,
        }];

        let result = resolve_tempids(datoms, &schema, &slate.db, &mut pm).await;

        assert!(result
            .unwrap_err()
            .to_string()
            .contains("[:db/retract ...] referenced tempid that did not upsert"));
    }

    #[tokio::test]
    async fn test_retract_tempid_entity_with_allocation_assert_still_errors() {
        let slate = in_memory_slate().await;
        let schema = tempid_test_schema();
        let mut pm = PartitionMap::new();
        let datoms = vec![
            DatomWithTempids {
                entity: IdOrTempId::TempId("t".to_string()),
                attribute: NAME_ATTR,
                value: ValueWithTempIds::Data(DataType::String("new".to_string())),
                op: DatomOp::Assert,
            },
            DatomWithTempids {
                entity: IdOrTempId::TempId("t".to_string()),
                attribute: AGE_ATTR,
                value: ValueWithTempIds::Data(DataType::Long(1)),
                op: DatomOp::Retract,
            },
        ];

        let result = resolve_tempids(datoms, &schema, &slate.db, &mut pm).await;

        assert!(result
            .unwrap_err()
            .to_string()
            .contains("[:db/retract ...] referenced tempid that did not upsert"));
    }

    #[tokio::test]
    async fn test_retract_tempid_entity_resolved_by_identity_upsert_succeeds() {
        let slate = in_memory_slate().await;
        let schema = tempid_test_schema();
        let mut pm = PartitionMap::new();
        seed_ident(slate.db.as_ref(), &schema, 42, kw!(:person/alice)).await;
        let datoms = vec![
            DatomWithTempids {
                entity: IdOrTempId::TempId("t".to_string()),
                attribute: DB_IDENT,
                value: ValueWithTempIds::Data(DataType::Keyword(kw!(:person/alice))),
                op: DatomOp::Assert,
            },
            DatomWithTempids {
                entity: IdOrTempId::TempId("t".to_string()),
                attribute: NAME_ATTR,
                value: ValueWithTempIds::Data(DataType::String("old".to_string())),
                op: DatomOp::Retract,
            },
        ];

        let resolved = resolve_tempids(datoms, &schema, &slate.db, &mut pm)
            .await
            .unwrap();

        assert!(resolved.iter().any(|d| d.entity == 42
            && d.attribute == NAME_ATTR
            && d.value == DataType::String("old".to_string())
            && d.op == DatomOp::Retract));
        assert!(
            pm.is_empty(),
            "upserted tempid should not allocate a new entid"
        );
    }

    #[tokio::test]
    async fn test_retract_tempref_value_without_upsert_errors() {
        let slate = in_memory_slate().await;
        let schema = tempid_test_schema();
        let mut pm = PartitionMap::new();
        let datoms = vec![DatomWithTempids {
            entity: IdOrTempId::Id(999),
            attribute: FOLLOWS_ATTR,
            value: ValueWithTempIds::TempRef("t".to_string()),
            op: DatomOp::Retract,
        }];

        let result = resolve_tempids(datoms, &schema, &slate.db, &mut pm).await;

        assert!(result
            .unwrap_err()
            .to_string()
            .contains("[:db/retract ...] referenced tempid that did not upsert"));
    }

    #[tokio::test]
    async fn test_retract_tempref_value_resolved_by_identity_upsert_succeeds() {
        let slate = in_memory_slate().await;
        let schema = tempid_test_schema();
        let mut pm = PartitionMap::new();
        seed_ident(slate.db.as_ref(), &schema, 42, kw!(:person/alice)).await;
        let datoms = vec![
            DatomWithTempids {
                entity: IdOrTempId::TempId("t".to_string()),
                attribute: DB_IDENT,
                value: ValueWithTempIds::Data(DataType::Keyword(kw!(:person/alice))),
                op: DatomOp::Assert,
            },
            DatomWithTempids {
                entity: IdOrTempId::Id(999),
                attribute: FOLLOWS_ATTR,
                value: ValueWithTempIds::TempRef("t".to_string()),
                op: DatomOp::Retract,
            },
        ];

        let resolved = resolve_tempids(datoms, &schema, &slate.db, &mut pm)
            .await
            .unwrap();

        assert!(resolved.iter().any(|d| d.entity == 999
            && d.attribute == FOLLOWS_ATTR
            && d.value == DataType::Long(42)
            && d.op == DatomOp::Retract));
        assert!(
            pm.is_empty(),
            "upserted tempid should not allocate a new entid"
        );
    }

    #[tokio::test]
    async fn test_resolve_db_ident_goes_to_db_partition() {
        let datoms = vec![DatomWithTempids {
            entity: IdOrTempId::TempId("schema-attr".to_string()),
            attribute: DB_IDENT,
            value: ValueWithTempIds::Data(DataType::Keyword(kw!(:my/attr))),
            op: DatomOp::Assert,
        }];
        let (resolved, _) = resolve(datoms).await;
        assert_eq!(extract_partition(resolved[0].entity), DB_PARTITION);
    }

    #[tokio::test]
    async fn test_resolve_regular_tempid_goes_to_user_partition() {
        let datoms = vec![DatomWithTempids {
            entity: IdOrTempId::TempId("user-entity".to_string()),
            attribute: NAME_ATTR,
            value: ValueWithTempIds::Data(DataType::String("alice".to_string())),
            op: DatomOp::Assert,
        }];
        let (resolved, _) = resolve(datoms).await;
        assert_eq!(extract_partition(resolved[0].entity), USER_PARTITION);
    }

    #[tokio::test]
    async fn test_resolve_id_passthrough() {
        let datoms = vec![DatomWithTempids {
            entity: IdOrTempId::Id(42),
            attribute: NAME_ATTR,
            value: ValueWithTempIds::Data(DataType::String("alice".to_string())),
            op: DatomOp::Assert,
        }];
        let (resolved, pm) = resolve(datoms).await;
        assert_eq!(resolved[0].entity, 42);
        assert!(pm.is_empty(), "no allocation for explicit IDs");
    }

    #[tokio::test]
    async fn test_resolve_counter_advances() {
        let slate = in_memory_slate().await;
        let schema = tempid_test_schema();
        let mut pm = PartitionMap::from([(USER_PARTITION, 5_i64)]);
        let datoms = vec![
            DatomWithTempids {
                entity: IdOrTempId::TempId("a".to_string()),
                attribute: NAME_ATTR,
                value: ValueWithTempIds::Data(DataType::String("a".to_string())),
                op: DatomOp::Assert,
            },
            DatomWithTempids {
                entity: IdOrTempId::TempId("b".to_string()),
                attribute: NAME_ATTR,
                value: ValueWithTempIds::Data(DataType::String("b".to_string())),
                op: DatomOp::Assert,
            },
        ];
        let resolved = resolve_tempids(datoms, &schema, &slate.db, &mut pm)
            .await
            .unwrap();
        let mut counters: Vec<i64> = resolved.iter().map(|d| extract_counter(d.entity)).collect();
        counters.sort();
        assert_eq!(counters, vec![5, 6]);
        assert_eq!(pm[&USER_PARTITION], 7);
    }
}
