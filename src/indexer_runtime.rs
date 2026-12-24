use anyhow::{anyhow, Context, Result};
use tokio::runtime::Handle;
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

/// A dedicated single-thread Tokio runtime pinned to one named OS thread
/// (such as `tpx-indexer` or `tpx-slate-writer`) so its work never queues
/// behind tasks on the shared worker pool. A current-thread runtime only runs
/// inside `block_on`, so the thread is spawned directly.
pub(crate) struct IndexerRuntime {
    pub(crate) handle: Handle,
    stop: CancellationToken,
    thread: Option<std::thread::JoinHandle<()>>,
    name: &'static str,
}

impl IndexerRuntime {
    pub(crate) async fn start() -> Result<Self> {
        Self::start_named("tpx-indexer").await
    }

    pub(crate) async fn start_slate_writer() -> Result<Self> {
        Self::start_named("tpx-slate-writer").await
    }

    pub(crate) async fn start_named(name: &'static str) -> Result<Self> {
        let stop = CancellationToken::new();
        let thread_stop = stop.clone();
        // Stops the thread if startup fails or this future is dropped before handing it over.
        let startup_guard = stop.clone().drop_guard();
        let (started, handle) = oneshot::channel();
        let thread = std::thread::Builder::new()
            .name(name.to_owned())
            .spawn(move || {
                // S3 I/O has its own runtime, but SlateDB spawns read tasks on the caller's runtime,
                // so an object store or log doing network I/O here must not panic for lack of a driver.
                let runtime = match tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                {
                    Ok(runtime) => runtime,
                    Err(error) => {
                        let _ = started.send(Err(error));
                        return;
                    }
                };
                let _ = started.send(Ok(runtime.handle().clone()));
                runtime.block_on(thread_stop.cancelled());
            })
            .with_context(|| format!("Failed to spawn the {name} thread"))?;
        let handle = handle
            .await
            .with_context(|| format!("{name} thread exited during startup"))?
            .with_context(|| format!("Failed to build the {name} runtime"))?;
        startup_guard.disarm();
        Ok(Self {
            handle,
            stop,
            thread: Some(thread),
            name,
        })
    }

    // Drops the tasks still on the runtime and joins the thread.
    pub(crate) async fn shutdown(mut self) -> Result<()> {
        self.stop.cancel();
        let Some(thread) = self.thread.take() else {
            return Ok(());
        };
        let name = self.name;
        tokio::task::spawn_blocking(move || thread.join())
            .await
            .with_context(|| format!("{name} thread join task panicked"))?
            .map_err(|_| anyhow!("{name} thread panicked"))
    }
}

impl Drop for IndexerRuntime {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[tokio::test]
    async fn tasks_run_on_the_indexer_thread() {
        let runtime = IndexerRuntime::start().await.unwrap();
        let name = runtime
            .handle
            .spawn(async { std::thread::current().name().map(str::to_owned) })
            .await
            .unwrap();
        assert_eq!(name.as_deref(), Some("tpx-indexer"));
        runtime.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn tasks_run_on_the_slate_writer_thread() {
        let runtime = IndexerRuntime::start_slate_writer().await.unwrap();
        let name = runtime
            .handle
            .spawn(async { std::thread::current().name().map(str::to_owned) })
            .await
            .unwrap();
        assert_eq!(name.as_deref(), Some("tpx-slate-writer"));
        runtime.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn drop_stops_the_runtime_and_its_tasks() {
        let runtime = IndexerRuntime::start().await.unwrap();
        let (sender, dropped) = oneshot::channel::<()>();
        runtime.handle.spawn(async move {
            let _sender = sender;
            std::future::pending::<()>().await
        });
        drop(runtime);
        let result = tokio::time::timeout(Duration::from_secs(5), dropped)
            .await
            .expect("indexer runtime kept running after drop");
        assert!(result.is_err());
    }
}
