//! Cooperative single-writer lease stored in object storage.
//!
//! Before opening a SlateDB database as writer, a node acquires a timed lease
//! object (`<object_path>/writer_lease.toml`) using conditional object-store
//! writes (`PutMode::Create` / `PutMode::Update`). This prevents a second node
//! from starting and fencing an active writer during normal operation, while
//! still allowing a standby writer to take over cleanly once a crashed writer's
//! lease expires. SlateDB's `writer_epoch` remains the authoritative fence.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, bail, Context, Result};
use chrono::Utc;
use serde::{Deserialize, Serialize};
use slatedb::object_store::path::Path as ObjectPath;
use slatedb::object_store::{
    Error as ObjectStoreError, ObjectStore, ObjectStoreExt, PutMode, PutOptions, PutPayload,
    UpdateVersion,
};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::{error, warn};
use uuid::Uuid;

const LEASE_FILENAME: &str = "writer_lease.toml";
pub(crate) const DEFAULT_LEASE_DURATION: Duration = Duration::from_secs(30);
pub(crate) const DEFAULT_RENEW_INTERVAL: Duration = Duration::from_secs(10);

#[derive(Debug, Clone, Copy)]
pub(crate) struct WriterLeaseConfig {
    pub(crate) lease_duration: Duration,
    pub(crate) renew_interval: Duration,
}

impl Default for WriterLeaseConfig {
    fn default() -> Self {
        Self {
            lease_duration: DEFAULT_LEASE_DURATION,
            renew_interval: DEFAULT_RENEW_INTERVAL,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
struct LeaseRecord {
    holder_id: String,
    epoch: u64,
    expires_at_ms: i64,
    lease_duration_ms: u64,
}

fn now_ms() -> i64 {
    Utc::now().timestamp_millis()
}

fn lease_object_path(object_path: &str) -> ObjectPath {
    let trimmed = object_path.trim_matches('/');
    if trimmed.is_empty() {
        ObjectPath::from(LEASE_FILENAME)
    } else {
        ObjectPath::from(format!("{trimmed}/{LEASE_FILENAME}"))
    }
}

fn encode_lease(record: &LeaseRecord) -> Result<PutPayload> {
    let text = toml::to_string(record).context("Failed to serialize writer lease")?;
    Ok(PutPayload::from(text))
}

fn decode_lease(bytes: &[u8]) -> Result<LeaseRecord> {
    let text = std::str::from_utf8(bytes).context("Writer lease is not valid UTF-8")?;
    toml::from_str(text).context("Failed to parse writer lease")
}

async fn put_conditional_update(
    store: &Arc<dyn ObjectStore>,
    path: &ObjectPath,
    record: &LeaseRecord,
    version: UpdateVersion,
) -> Result<UpdateVersion, ObjectStoreError> {
    let payload = encode_lease(record).map_err(|e| ObjectStoreError::Generic {
        store: "writer_lease",
        source: e.into(),
    })?;
    match store
        .put_opts(
            path,
            payload.clone(),
            PutOptions::from(PutMode::Update(version)),
        )
        .await
    {
        Ok(res) => Ok(UpdateVersion {
            e_tag: res.e_tag,
            version: res.version,
        }),
        // LocalFileSystem does not implement PutMode::Update; fall back to atomic rename overwrite.
        Err(ObjectStoreError::NotImplemented { .. }) => {
            let res = store
                .put_opts(path, payload, PutOptions::from(PutMode::Overwrite))
                .await?;
            Ok(UpdateVersion {
                e_tag: res.e_tag,
                version: res.version,
            })
        }
        Err(err) => Err(err),
    }
}

async fn read_lease(
    store: &Arc<dyn ObjectStore>,
    path: &ObjectPath,
) -> Result<Option<(LeaseRecord, UpdateVersion)>> {
    match store.get(path).await {
        Ok(result) => {
            let version = UpdateVersion {
                e_tag: result.meta.e_tag.clone(),
                version: result.meta.version.clone(),
            };
            let bytes = result.bytes().await?;
            let record = decode_lease(&bytes)?;
            Ok(Some((record, version)))
        }
        Err(ObjectStoreError::NotFound { .. }) => Ok(None),
        Err(err) => Err(anyhow!("Failed to read writer lease: {err}")),
    }
}

/// Active writer lease held by the single writer node.
pub(crate) struct WriterLease {
    object_store: Arc<dyn ObjectStore>,
    lease_path: ObjectPath,
    holder_id: String,
    cancel: CancellationToken,
    lost: Arc<AtomicBool>,
    renew_task: Option<JoinHandle<()>>,
}

impl WriterLease {
    /// Acquire the writer lease before opening SlateDB as writer.
    ///
    /// Succeeds when no lease exists or when the existing lease has expired.
    /// Fails if another active writer holds an unexpired lease.
    pub(crate) async fn acquire(
        object_store: Arc<dyn ObjectStore>,
        object_path: &str,
        config: WriterLeaseConfig,
    ) -> Result<Self> {
        let lease_path = lease_object_path(object_path);
        let holder_id = Uuid::new_v4().to_string();
        let lease_duration_ms = config.lease_duration.as_millis().max(1) as u64;

        let initial_record = LeaseRecord {
            holder_id: holder_id.clone(),
            epoch: 1,
            expires_at_ms: now_ms() + lease_duration_ms as i64,
            lease_duration_ms,
        };

        let (mut record, mut version) = match object_store
            .put_opts(
                &lease_path,
                encode_lease(&initial_record)?,
                PutOptions::from(PutMode::Create),
            )
            .await
        {
            Ok(res) => (
                initial_record,
                UpdateVersion {
                    e_tag: res.e_tag,
                    version: res.version,
                },
            ),
            Err(ObjectStoreError::AlreadyExists { .. }) => {
                let Some((existing, existing_version)) =
                    read_lease(&object_store, &lease_path).await?
                else {
                    // Lease disappeared between create and get; retry create once.
                    let res = object_store
                        .put_opts(
                            &lease_path,
                            encode_lease(&initial_record)?,
                            PutOptions::from(PutMode::Create),
                        )
                        .await
                        .map_err(|e| anyhow!("Failed to acquire writer lease: {e}"))?;
                    return Ok(Self::start_renewal(
                        object_store,
                        lease_path,
                        initial_record,
                        UpdateVersion {
                            e_tag: res.e_tag,
                            version: res.version,
                        },
                        config.renew_interval,
                    ));
                };

                let now = now_ms();
                if now < existing.expires_at_ms {
                    let remaining_ms = existing.expires_at_ms - now;
                    bail!(
                        "Writer lease is already held by {} (epoch {}, {} ms remaining)",
                        existing.holder_id,
                        existing.epoch,
                        remaining_ms
                    );
                }

                let takeover = LeaseRecord {
                    holder_id: holder_id.clone(),
                    epoch: existing.epoch + 1,
                    expires_at_ms: now + lease_duration_ms as i64,
                    lease_duration_ms,
                };
                let new_version = put_conditional_update(
                    &object_store,
                    &lease_path,
                    &takeover,
                    existing_version,
                )
                .await
                .map_err(|e| {
                    anyhow!("Failed to take over expired writer lease (concurrent writer?): {e}")
                })?;
                (takeover, new_version)
            }
            Err(err) => return Err(anyhow!("Failed to create writer lease: {err}")),
        };

        record.expires_at_ms = now_ms() + lease_duration_ms as i64;
        // Keep the exact version returned from the successful acquire put.
        let _ = &mut version;
        Ok(Self::start_renewal(
            object_store,
            lease_path,
            record,
            version,
            config.renew_interval,
        ))
    }

    fn start_renewal(
        object_store: Arc<dyn ObjectStore>,
        lease_path: ObjectPath,
        mut record: LeaseRecord,
        mut version: UpdateVersion,
        renew_interval: Duration,
    ) -> Self {
        let holder_id = record.holder_id.clone();
        let cancel = CancellationToken::new();
        let lost = Arc::new(AtomicBool::new(false));

        let task_store = Arc::clone(&object_store);
        let task_path = lease_path.clone();
        let task_cancel = cancel.clone();
        let task_lost = Arc::clone(&lost);

        let renew_task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = task_cancel.cancelled() => break,
                    _ = tokio::time::sleep(renew_interval) => {}
                }
                if task_cancel.is_cancelled() {
                    break;
                }
                record.expires_at_ms = now_ms() + record.lease_duration_ms as i64;
                match put_conditional_update(&task_store, &task_path, &record, version.clone())
                    .await
                {
                    Ok(next_version) => {
                        version = next_version;
                    }
                    Err(ObjectStoreError::Precondition { .. }) => {
                        error!(
                            "Writer lease {} (epoch {}) was superseded by another writer",
                            record.holder_id, record.epoch
                        );
                        task_lost.store(true, Ordering::SeqCst);
                        break;
                    }
                    Err(err) => {
                        warn!(
                            "Transient error renewing writer lease {}: {err}",
                            record.holder_id
                        );
                    }
                }
            }
        });

        Self {
            object_store,
            lease_path,
            holder_id,
            cancel,
            lost,
            renew_task: Some(renew_task),
        }
    }

    #[cfg(test)]
    pub(crate) fn holder_id(&self) -> &str {
        &self.holder_id
    }

    pub(crate) fn is_lost(&self) -> bool {
        self.lost.load(Ordering::SeqCst)
    }

    /// Stop background renewal and delete the lease object if this writer still owns it.
    pub(crate) async fn release(mut self) -> Result<()> {
        self.cancel.cancel();
        if let Some(task) = self.renew_task.take() {
            let _ = task.await;
        }
        if let Some((current, _)) = read_lease(&self.object_store, &self.lease_path).await? {
            if current.holder_id == self.holder_id {
                match self.object_store.delete(&self.lease_path).await {
                    Ok(()) | Err(ObjectStoreError::NotFound { .. }) => {}
                    Err(err) => return Err(anyhow!("Failed to delete writer lease: {err}")),
                }
            }
        }
        Ok(())
    }
}

impl Drop for WriterLease {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use slatedb::object_store::local::LocalFileSystem;
    use slatedb::object_store::memory::InMemory;

    #[tokio::test]
    async fn test_acquire_and_release_in_memory() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let lease = WriterLease::acquire(store.clone(), "triplox", WriterLeaseConfig::default())
            .await
            .unwrap();
        assert!(!lease.is_lost());
        let holder = lease.holder_id().to_string();

        // Release deletes the lease so a new writer can acquire right away.
        lease.release().await.unwrap();

        let lease2 = WriterLease::acquire(store, "triplox", WriterLeaseConfig::default())
            .await
            .unwrap();
        assert_ne!(lease2.holder_id(), holder);
        lease2.release().await.unwrap();
    }

    #[tokio::test]
    async fn test_second_writer_rejected_while_lease_active() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let lease1 = WriterLease::acquire(store.clone(), "triplox", WriterLeaseConfig::default())
            .await
            .unwrap();

        let err = WriterLease::acquire(store, "triplox", WriterLeaseConfig::default())
            .await
            .err()
            .expect("second writer must be rejected while lease is active");
        assert!(err.to_string().contains("already held"), "got: {err}");

        lease1.release().await.unwrap();
    }

    #[tokio::test]
    async fn test_expired_lease_taken_over_by_standby() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let short = WriterLeaseConfig {
            lease_duration: Duration::from_millis(40),
            renew_interval: Duration::from_secs(60),
        };
        let lease1 = WriterLease::acquire(store.clone(), "triplox", short)
            .await
            .unwrap();
        // Simulate crash without releasing: drop stops renewal without deleting object.
        drop(lease1);

        tokio::time::sleep(Duration::from_millis(60)).await;

        let lease2 = WriterLease::acquire(store, "triplox", WriterLeaseConfig::default())
            .await
            .expect("standby should take over expired lease");
        assert!(!lease2.is_lost());
        lease2.release().await.unwrap();
    }

    #[tokio::test]
    async fn test_background_renewal_keeps_lease_alive() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let fast = WriterLeaseConfig {
            lease_duration: Duration::from_millis(80),
            renew_interval: Duration::from_millis(20),
        };
        let lease1 = WriterLease::acquire(store.clone(), "triplox", fast)
            .await
            .unwrap();

        tokio::time::sleep(Duration::from_millis(120)).await;
        assert!(!lease1.is_lost());

        // Lease was renewed, so a second writer is still rejected.
        assert!(WriterLease::acquire(store, "triplox", fast).await.is_err());

        lease1.release().await.unwrap();
    }

    #[tokio::test]
    async fn test_acquire_and_release_local_filesystem() {
        let dir = tempfile::tempdir().unwrap();
        let store: Arc<dyn ObjectStore> = Arc::new(
            LocalFileSystem::new_with_prefix(dir.path())
                .unwrap()
                .with_fsync(true),
        );
        let fast = WriterLeaseConfig {
            lease_duration: Duration::from_millis(80),
            renew_interval: Duration::from_millis(20),
        };
        let lease1 = WriterLease::acquire(store.clone(), "triplox", fast)
            .await
            .unwrap();
        assert!(WriterLease::acquire(store.clone(), "triplox", fast)
            .await
            .is_err());
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!lease1.is_lost());
        lease1.release().await.unwrap();

        let lease2 = WriterLease::acquire(store, "triplox", fast).await.unwrap();
        lease2.release().await.unwrap();
    }
}
