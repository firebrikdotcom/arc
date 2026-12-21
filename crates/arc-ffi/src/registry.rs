use crate::{CoreKey, FfiError, FfiRuntime};
use arc_core::aggregate::Aggregate;
use arc_stack::SharedStack;
use std::{
    any::{Any, TypeId},
    collections::HashMap,
    future::Future,
    sync::{Arc, Mutex, OnceLock},
};
use tokio::sync::watch;

/// Shared infrastructure core; monomorphic application wrappers own FFI exports.
pub struct FfiCore<A: Aggregate + 'static> {
    runtime: Arc<FfiRuntime>,
    stack: SharedStack<A>,
}

impl<A: Aggregate + 'static> FfiCore<A> {
    pub fn stack(&self) -> SharedStack<A> {
        self.stack.clone()
    }

    /// Execute the closure and its future on the core runtime, preserving domain errors.
    pub async fn run<T, E, F, Fut>(&self, operation: F) -> Result<T, E>
    where
        F: FnOnce(SharedStack<A>) -> Fut + Send + 'static,
        Fut: Future<Output = Result<T, E>> + Send + 'static,
        T: Send + 'static,
        E: From<FfiError> + Send + 'static,
    {
        let owner = self.runtime.clone();
        let stack = self.stack();
        self.runtime
            .run(async move {
                let _owner = owner;
                operation(stack).await
            })
            .await
            .map_err(E::from)?
    }
}

type Outcome<A> = Option<Result<Arc<FfiCore<A>>, FfiError>>;
enum State<A: Aggregate + 'static> {
    Idle,
    Running(watch::Sender<Outcome<A>>),
    Ready(Arc<FfiCore<A>>),
}
struct Cell<A: Aggregate + 'static> {
    configuration: String,
    state: State<A>,
}
struct Entry<A: Aggregate + 'static> {
    cell: Mutex<Cell<A>>,
}
type Entries = HashMap<(TypeId, CoreKey), Arc<dyn Any + Send + Sync>>;
/// Per database: each projection name its ready cores run, and the aggregate
/// (`TypeId`, type name) whose core runs it.
type ProjectionOwners = HashMap<CoreKey, HashMap<String, (TypeId, &'static str)>>;

/// One retained core per aggregate/database in this registry. No cross-process lock.
pub struct CoreRegistry {
    runtime: Arc<FfiRuntime>,
    entries: Mutex<Entries>,
    projections: Arc<Mutex<ProjectionOwners>>,
}

impl CoreRegistry {
    /// Singleton for this linked component. Separately loaded libraries are independent.
    pub fn process() -> Result<Arc<Self>, FfiError> {
        static PROCESS: OnceLock<Mutex<Option<Arc<CoreRegistry>>>> = OnceLock::new();
        let mut process = PROCESS.get_or_init(|| Mutex::new(None)).lock().unwrap();
        if let Some(registry) = process.as_ref() {
            return Ok(registry.clone());
        }
        let registry = Self::new(FfiRuntime::new()?);
        *process = Some(registry.clone());
        Ok(registry)
    }

    pub fn new(runtime: Arc<FfiRuntime>) -> Arc<Self> {
        Arc::new(Self {
            runtime,
            entries: Mutex::new(HashMap::new()),
            projections: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    /// Initialize once on the owned runtime. Failed attempts are retryable explicitly,
    /// with the same or a corrected `configuration_id`; a different ID is a conflict
    /// only while a core is initializing or ready.
    /// Callbacks must be idempotent and must never await opening their own key.
    pub async fn open<A, F, Fut>(
        self: &Arc<Self>,
        key: CoreKey,
        configuration_id: String,
        initialize: F,
    ) -> Result<Arc<FfiCore<A>>, FfiError>
    where
        A: Aggregate + 'static,
        F: FnOnce(CoreKey) -> Fut + Send + 'static,
        Fut: Future<Output = Result<SharedStack<A>, FfiError>> + Send + 'static,
    {
        if configuration_id.trim().is_empty() {
            return Err(FfiError::InvalidConfiguration.logged("core_registration"));
        }
        let entry = {
            let mut entries = self.entries.lock().unwrap();
            entries
                .entry((TypeId::of::<A>(), key.clone()))
                .or_insert_with(|| {
                    Arc::new(Entry::<A> {
                        cell: Mutex::new(Cell {
                            configuration: configuration_id.clone(),
                            state: State::Idle,
                        }),
                    })
                })
                .clone()
                .downcast::<Entry<A>>()
                .expect("aggregate TypeId matches entry")
        };
        let mut receiver = {
            let mut cell = entry.cell.lock().unwrap();
            // An entry without a core (never opened or failed) accepts a new configuration.
            if matches!(cell.state, State::Idle) {
                cell.configuration = configuration_id;
            } else if cell.configuration != configuration_id {
                return Err(FfiError::ConfigurationConflict.logged("core_registration"));
            }
            match &cell.state {
                State::Ready(core) => return Ok(core.clone()),
                State::Running(sender) => sender.subscribe(),
                State::Idle => {
                    let (sender, receiver) = watch::channel(None);
                    cell.state = State::Running(sender.clone());
                    let entry = entry.clone();
                    let runtime = self.runtime.clone();
                    let projections = self.projections.clone();
                    let database = key.clone();
                    // Supervisor and initializer are detached from the opener. User code
                    // executes only in the inner task, whose panic cannot strand the cell.
                    self.runtime.handle.spawn(async move {
                        let initialized = runtime
                            .handle
                            .spawn(async move { initialize(key).await })
                            .await;
                        let result = match initialized {
                            Ok(Ok(stack)) => claim_projection_names::<A>(
                                &projections,
                                database,
                                &stack.projection_engine.projection_names(),
                            )
                            .map(|()| Arc::new(FfiCore { runtime, stack })),
                            Ok(Err(error)) => Err(error.logged("core_initialization")),
                            Err(error) if error.is_panic() => {
                                Err(FfiError::InitializationPanicked.logged("core_initialization"))
                            }
                            Err(_) => Err(FfiError::TaskCancelled.logged("core_initialization")),
                        };
                        let mut cell = entry.cell.lock().unwrap();
                        cell.state = match &result {
                            Ok(core) => State::Ready(core.clone()),
                            Err(_) => State::Idle,
                        };
                        sender.send_replace(Some(result));
                    });
                    receiver
                }
            }
        };
        loop {
            if let Some(result) = receiver.borrow_and_update().clone() {
                return result;
            }
            receiver
                .changed()
                .await
                .map_err(|_| FfiError::TaskCancelled.logged("core_wait"))?;
        }
    }
}

/// Record the projection names of an aggregate's new core on `database`, or
/// refuse them when another aggregate's core on the same database already
/// runs one of them, or the core runs one twice. A projection's name is its
/// checkpoint identity, so two engines sharing one would share one rebuild
/// marker and one set of checkpoints (ADR 0006); this is the rule `arc serve`
/// enforces across its aggregate registrations.
fn claim_projection_names<A: 'static>(
    projections: &Mutex<ProjectionOwners>,
    database: CoreKey,
    names: &[String],
) -> Result<(), FfiError> {
    let aggregate = TypeId::of::<A>();
    let aggregate_name = std::any::type_name::<A>();
    let mut projections = projections.lock().unwrap();
    let owners = projections.entry(database).or_default();
    let others = owners
        .iter()
        .filter(|(_, (owner, _))| *owner != aggregate)
        .map(|(name, (_, owner_name))| (*owner_name, name.as_str()));
    let opening = names.iter().map(|name| (aggregate_name, name.as_str()));
    if let Some(shared) = arc_core::projection::find_shared_projection_name(others.chain(opening)) {
        // Projection and aggregate names are application identifiers, never
        // paths, DSNs or data.
        tracing::error!(
            projection = %shared.name,
            aggregates = ?shared.aggregates,
            "projection name already used on this database"
        );
        return Err(FfiError::ProjectionNameConflict.logged("core_initialization"));
    }
    owners.retain(|_, (owner, _)| *owner != aggregate);
    owners.extend(
        names
            .iter()
            .map(|name| (name.clone(), (aggregate, aggregate_name))),
    );
    Ok(())
}
