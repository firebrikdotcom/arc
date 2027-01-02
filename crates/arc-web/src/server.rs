//! The server's lifecycle as the application sees it: the handle that stops it, and what it reports.
//! `commands::lifecycle` runs it. Guide: `docs/server-hooks.md`.
use arc_core::projection::SyncFailure;
use futures::future::BoxFuture;
use futures::FutureExt;
use std::fmt;
use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tokio::sync::watch;
use tracing::{error, info};

/// Where a server is in its life.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ServerState {
    /// The port is not open yet.
    #[default]
    Starting,
    /// It serves reads and writes.
    Active,
    /// It no longer takes requests.
    Stopping,
    /// `serve` has returned, or its future was dropped.
    Stopped,
}

/// Stops the server from application code. From [`ArcAppBuilder::server_handle`]; clones are the
/// same handle.
///
/// [`ArcAppBuilder::server_handle`]: crate::ArcAppBuilder::server_handle
#[derive(Clone)]
pub struct ServerHandle {
    control: Arc<Control>,
}

impl ServerHandle {
    pub(crate) fn taken(control: &Arc<Control>) -> Self {
        control.handle_taken.store(true, Ordering::SeqCst);
        Self {
            control: control.clone(),
        }
    }

    /// Stop the server the way SIGTERM does: no new requests, requests in progress get up to 30
    /// seconds, then Arc drains its own work. Before the port is open it cancels the start. In both
    /// cases `serve` returns `Ok(())`.
    ///
    /// It only asks, and returns at once, so a request handler can call it. Calling it again, or
    /// after the server ended, does nothing; calling it before `serve` counts.
    ///
    /// Requests in progress can still write until they end. Use a write guard
    /// (`PostgresEventStore::with_write_guard`) where that must not happen.
    pub fn stop(&self) {
        self.control.stop_with(StopKind::Handle);
    }

    /// Where the server is now.
    pub fn state(&self) -> ServerState {
        *self.control.state.borrow()
    }
}

impl fmt::Debug for ServerHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ServerHandle")
            .field("state", &self.state())
            .finish_non_exhaustive()
    }
}

/// Who asked the server to stop, and how.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StopKind {
    Handle,
    /// SIGTERM.
    Graceful,
    /// SIGINT or SIGQUIT: requests in progress are cut off.
    Forced,
}

pub(crate) type HookFuture = BoxFuture<'static, io::Result<()>>;
pub(crate) type StartupHook = Box<dyn FnOnce() -> HookFuture + Send>;
pub(crate) type ReadyHook = Box<dyn FnOnce(Ready) -> HookFuture + Send>;
pub(crate) type ShutdownHook = Box<dyn FnOnce(ShutdownReport) -> HookFuture + Send>;

/// The hooks of the application, in registration order.
#[derive(Default)]
pub(crate) struct Hooks {
    pub(crate) startup: Vec<StartupHook>,
    pub(crate) ready: Vec<ReadyHook>,
    pub(crate) shutdown: Vec<ShutdownHook>,
}

impl Hooks {
    pub(crate) fn is_empty(&self) -> bool {
        self.startup.is_empty() && self.ready.is_empty() && self.shutdown.is_empty()
    }
}

/// Run the ready hooks one after another, up to the first error.
pub(crate) async fn run_ready_hooks(hooks: Vec<ReadyHook>, ready: Ready) -> io::Result<()> {
    for hook in hooks {
        let ready = ready.clone();
        run_hook("ready", || hook(ready)).await?;
    }
    Ok(())
}

/// Run one hook. A panic in it is an error: the other steps of the server's end still have to run.
pub(crate) async fn run_hook(name: &str, hook: impl FnOnce() -> HookFuture) -> io::Result<()> {
    let outcome = AssertUnwindSafe(async { hook().await })
        .catch_unwind()
        .await
        .unwrap_or_else(|panic| {
            let text = panic_text(panic.as_ref());
            Err(io::Error::other(format!("{name} hook panicked: {text}")))
        });
    if let Err(error) = &outcome {
        error!("{name} hook failed: {error}");
    }
    outcome
}

fn panic_text(panic: &(dyn std::any::Any + Send)) -> &str {
    match (panic.downcast_ref::<&str>(), panic.downcast_ref::<String>()) {
        (Some(text), _) => text,
        (_, Some(text)) => text,
        _ => "no message",
    }
}

/// What the handles and the running server share.
#[derive(Default)]
pub(crate) struct Control {
    /// The first request to stop; later ones change nothing.
    stop: watch::Sender<Option<StopKind>>,
    state: watch::Sender<ServerState>,
    handle_taken: AtomicBool,
}

impl Control {
    fn stop_with(&self, kind: StopKind) {
        self.stop.send_if_modified(|stop| {
            let first = stop.is_none();
            if first {
                *stop = Some(kind);
            }
            first
        });
    }

    pub(crate) fn stop_requested(&self) -> Option<StopKind> {
        *self.stop.borrow()
    }

    /// Wait for a request to stop.
    pub(crate) async fn stopped(&self) -> StopKind {
        let mut stop = self.stop.subscribe();
        loop {
            if let Some(kind) = *stop.borrow_and_update() {
                return kind;
            }
            if stop.changed().await.is_err() {
                // Not while `self` holds the sender.
                std::future::pending::<()>().await;
            }
        }
    }

    /// Run `work`, or drop it and return `None` when a stop is requested before it finished.
    pub(crate) async fn unless_stopped<T>(&self, work: impl Future<Output = T>) -> Option<T> {
        if self.stop_requested().is_some() {
            return None;
        }
        tokio::select! {
            biased;
            done = work => Some(done),
            _ = self.stopped() => None,
        }
    }

    pub(crate) fn handle_taken(&self) -> bool {
        self.handle_taken.load(Ordering::SeqCst)
    }

    pub(crate) fn enter(&self, state: ServerState) {
        self.state.send_replace(state);
    }
}

/// Turns the signals that end a server into a stop, until it is dropped.
pub(crate) struct SignalListener(tokio::task::JoinHandle<()>);

impl SignalListener {
    /// Listening starts before this returns.
    pub(crate) fn start(control: Arc<Control>) -> io::Result<Self> {
        #[cfg(unix)]
        let received = {
            use tokio::signal::unix::{signal, SignalKind};
            let mut terminate = signal(SignalKind::terminate())?;
            let mut interrupt = signal(SignalKind::interrupt())?;
            let mut quit = signal(SignalKind::quit())?;
            async move {
                tokio::select! {
                    _ = terminate.recv() => ("SIGTERM", StopKind::Graceful),
                    _ = interrupt.recv() => ("SIGINT", StopKind::Forced),
                    _ = quit.recv() => ("SIGQUIT", StopKind::Forced),
                }
            }
        };
        #[cfg(not(unix))]
        let received = async {
            if tokio::signal::ctrl_c().await.is_err() {
                std::future::pending::<()>().await;
            }
            ("Ctrl-C", StopKind::Forced)
        };
        Ok(Self(tokio::spawn(async move {
            let (signal, kind) = received.await;
            info!("{signal} received; stopping");
            control.stop_with(kind);
        })))
    }
}

impl Drop for SignalListener {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// A server that answers requests, for [`ArcAppBuilder::on_ready`].
///
/// [`ArcAppBuilder::on_ready`]: crate::ArcAppBuilder::on_ready
#[derive(Clone, Debug)]
pub struct Ready {
    addresses: Vec<SocketAddr>,
    handle: ServerHandle,
    state: ServerState,
    projection_failures: Vec<SyncFailure>,
}

impl Ready {
    pub(crate) fn new(
        addresses: Vec<SocketAddr>,
        control: &Arc<Control>,
        projection_failures: Vec<SyncFailure>,
    ) -> Self {
        let handle = ServerHandle {
            control: control.clone(),
        };
        Self {
            addresses,
            state: handle.state(),
            handle,
            projection_failures,
        }
    }

    /// The addresses that the server listens on, with the real port when it was started with 0.
    pub fn addresses(&self) -> &[SocketAddr] {
        &self.addresses
    }

    /// The handle that stops this server.
    pub fn handle(&self) -> ServerHandle {
        self.handle.clone()
    }

    /// The state of the server when the hook was called.
    pub fn state(&self) -> ServerState {
        self.state
    }

    /// The projections, or aggregates of one, that the startup sync could not bring up to date.
    /// Their read models keep their last state; the periodic catch-up tries again.
    pub fn projection_failures(&self) -> &[SyncFailure] {
        &self.projection_failures
    }
}

/// How the end of the server went, for [`ArcAppBuilder::on_shutdown`]: what did not finish in the
/// time that Arc gives it.
///
/// Work that timed out can still be running, so even a clean report does not replace a write guard.
///
/// [`ArcAppBuilder::on_shutdown`]: crate::ArcAppBuilder::on_shutdown
#[non_exhaustive]
#[derive(Clone, Debug, Default)]
pub struct ShutdownReport {
    /// The aggregate types whose after-response deliveries were still running after ten seconds.
    pub deliveries_timed_out: Vec<String>,
    /// The publication acknowledgements that could not be stored. Their events are delivered again.
    pub flush_failures: Vec<FlushFailure>,
    /// The publication relay or the projection catch-up did not finish its pass within ten
    /// seconds and was aborted.
    pub background_timed_out: bool,
    /// Something was cut off instead of ending by itself: the start, or requests that were still
    /// running after 30 seconds or at a SIGINT or SIGQUIT. A database statement of it can still be
    /// running.
    pub work_cut_off: bool,
}

impl ShutdownReport {
    /// A report of a clean end.
    pub fn new() -> Self {
        Self::default()
    }

    /// Whether everything ended in time.
    pub fn is_clean(&self) -> bool {
        self.deliveries_timed_out.is_empty()
            && self.flush_failures.is_empty()
            && !self.background_timed_out
            && !self.work_cut_off
    }
}

/// The acknowledgements of one aggregate that [`ShutdownReport`] reports as not stored.
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FlushFailure {
    pub aggregate_type: String,
    pub error: String,
}

impl FlushFailure {
    pub fn new(aggregate_type: impl Into<String>, error: impl Into<String>) -> Self {
        Self {
            aggregate_type: aggregate_type.into(),
            error: error.into(),
        }
    }
}
