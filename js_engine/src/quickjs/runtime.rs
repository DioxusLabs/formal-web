//! The QuickJS runtime shared by an agent's realms, and per-realm state.

use std::any::{Any, TypeId};
use std::cell::{Cell, RefCell, UnsafeCell};
use std::collections::{HashMap, VecDeque};
use std::ptr::NonNull;
use std::rc::Rc;

use rquickjs_sys as qjs;

use crate::RealmJob;

use super::gc;
use super::handle::Handle;
use super::prelude;
use super::types::{QjsObject, QjsTypes};

/// Class ids of engine-native objects that the C API has no predicate for.
#[derive(Clone, Copy)]
pub(crate) struct NativeClassIds {
    pub(crate) boolean: qjs::JSClassID,
    pub(crate) number: qjs::JSClassID,
    pub(crate) string: qjs::JSClassID,
    pub(crate) bigint: qjs::JSClassID,
    pub(crate) shared_array_buffer: qjs::JSClassID,
    pub(crate) generator: qjs::JSClassID,
    pub(crate) async_generator: qjs::JSClassID,
}

/// Platform data attached to an object the engine created, such as a realm's
/// global object.
struct Association {
    /// Identity of the realm's context; never dereferenced.
    realm: *mut qjs::JSContext,
    object: usize,
    holder: QjsObject,
}

#[cfg(test)]
thread_local! {
    /// Runtimes created and not yet freed on this thread.
    pub(crate) static LIVE_RUNTIMES: Cell<usize> = const { Cell::new(0) };
}

pub(crate) struct RuntimeState {
    runtime: *mut qjs::JSRuntime,
    /// Evaluates operations that are independent of any realm.
    base_context: *mut qjs::JSContext,
    base_helpers: qjs::JSValue,
    /// Owned references held by Rust, both on the Rust stack and inside
    /// objects of the JS heap.
    handles: Cell<usize>,
    /// Realms that an engine still owns.
    realms: Cell<usize>,
    /// Nesting depth of operations that may run finalizers.
    releasing: Cell<usize>,
    /// Contexts of closed realms. A queued QuickJS job refers to its context
    /// without owning it, so these are released once the queue is empty.
    retired: RefCell<Vec<*mut qjs::JSContext>>,
    associations: RefCell<Vec<Association>>,
    pub(crate) cell_class: qjs::JSClassID,
    pub(crate) platform_class: qjs::JSClassID,
    pub(crate) function_class: qjs::JSClassID,
    pub(crate) native_classes: NativeClassIds,
}

/// A pointer to the runtime state, valid while a realm or a handle exists.
#[derive(Clone, Copy)]
pub(crate) struct SharedRuntime(NonNull<RuntimeState>);

impl std::ops::Deref for SharedRuntime {
    type Target = RuntimeState;

    fn deref(&self) -> &RuntimeState {
        // SAFETY: `RuntimeState` is freed by `release_if_unused` only when no
        // realm and no handle is left, and every holder of a `SharedRuntime`
        // is one of those or is owned by one.
        unsafe { self.0.as_ref() }
    }
}

impl PartialEq for SharedRuntime {
    fn eq(&self, other: &Self) -> bool {
        self.0 == other.0
    }
}

impl SharedRuntime {
    pub(crate) fn new() -> Self {
        // SAFETY: creates an independent runtime; null is checked.
        let runtime = unsafe { qjs::JS_NewRuntime() };
        assert!(!runtime.is_null(), "QuickJS runtime allocation failed");
        // SAFETY: `runtime` is live.
        let base_context = unsafe { qjs::JS_NewContext(runtime) };
        assert!(!base_context.is_null(), "QuickJS context allocation failed");
        let classes = gc::register_classes(runtime);
        let helpers = prelude::evaluate(base_context);
        let native_classes = prelude::native_class_ids(base_context, helpers);
        let state = Box::new(RuntimeState {
            runtime,
            base_context,
            base_helpers: helpers,
            handles: Cell::new(0),
            realms: Cell::new(0),
            releasing: Cell::new(0),
            retired: RefCell::new(Vec::new()),
            associations: RefCell::new(Vec::new()),
            cell_class: classes.cell,
            platform_class: classes.platform,
            function_class: classes.function,
            native_classes,
        });
        #[cfg(test)]
        LIVE_RUNTIMES.set(LIVE_RUNTIMES.get() + 1);
        Self(NonNull::from(Box::leak(state)))
    }

    pub(crate) fn runtime(self) -> *mut qjs::JSRuntime {
        self.runtime
    }

    fn release_if_unused(self) {
        if self.realms.get() != 0 || self.releasing.get() != 0 {
            return;
        }
        self.releasing.set(1);
        self.release_retired_contexts();
        // SAFETY: the runtime is live, and no other operation is running.
        unsafe { qjs::JS_RunGC(self.runtime()) };
        self.releasing.set(0);
        if self.handles.get() != 0 {
            return;
        }
        // SAFETY: no realm and no handle refers to the runtime, so nothing
        // uses it or the state after this block.
        unsafe {
            let state = Box::from_raw(self.0.as_ptr());
            qjs::JS_FreeValueRT(state.runtime, state.base_helpers);
            qjs::JS_FreeContext(state.base_context);
            qjs::JS_FreeRuntime(state.runtime);
        }
        #[cfg(test)]
        LIVE_RUNTIMES.set(LIVE_RUNTIMES.get() - 1);
    }

    /// Releases one handle's reference through `release`.
    pub(crate) fn handle_dropped(self, release: impl FnOnce()) {
        self.releasing.set(self.releasing.get() + 1);
        release();
        self.releasing.set(self.releasing.get() - 1);
        let handles = self.handles.get();
        assert!(handles > 0, "more QuickJS handles dropped than created");
        self.handles.set(handles - 1);
        self.release_if_unused();
    }

    fn release_retired_contexts(self) {
        let retired = std::mem::take(&mut *self.retired.borrow_mut());
        for context in retired {
            // SAFETY: each entry owns one reference to its context.
            unsafe { qjs::JS_FreeContext(context) };
        }
    }

    /// Called when the job queue is empty.
    pub(crate) fn jobs_drained(self) {
        self.release_retired_contexts();
    }

    pub(crate) fn associate(self, realm: &QjsRealm, object: &QjsObject, holder: QjsObject) {
        self.associations.borrow_mut().push(Association {
            realm: realm.context(),
            object: object.0.address(),
            holder,
        });
    }

    pub(crate) fn associated(self, object: &QjsObject) -> Option<QjsObject> {
        let address = object.0.address();
        self.associations
            .borrow()
            .iter()
            .find(|entry| entry.object == address)
            .map(|entry| entry.holder.clone())
    }
}

impl RuntimeState {
    pub(crate) fn base_context(&self) -> *mut qjs::JSContext {
        self.base_context
    }

    pub(crate) fn base_helpers(&self) -> qjs::JSValue {
        self.base_helpers
    }

    pub(crate) fn handle_created(&self) {
        self.handles.set(self.handles.get() + 1);
    }

    #[cfg(test)]
    pub(crate) fn live_handles(&self) -> usize {
        self.handles.get()
    }
}

/// Host state of one realm.
pub(crate) struct RealmState {
    shared: SharedRuntime,
    context: *mut qjs::JSContext,
    /// Accessed through the `&self`/`&mut self` of the realm's engine.
    pub(crate) host_any: UnsafeCell<HashMap<TypeId, Box<dyn Any>>>,
    pub(crate) jobs: Rc<RefCell<VecDeque<RealmJob<QjsTypes>>>>,
}

/// A realm: its context, the helper functions evaluated in it, and its host
/// state.
///
/// The helpers are functions of the realm, so a traced reference to them keeps
/// the context alive without rooting it.
#[derive(Clone)]
pub struct QjsRealm {
    pub(crate) state: Rc<RealmState>,
    pub(crate) helpers: QjsObject,
}

impl PartialEq for QjsRealm {
    fn eq(&self, other: &Self) -> bool {
        self.context() == other.context()
    }
}

impl QjsRealm {
    pub(crate) fn new(shared: SharedRuntime) -> Self {
        // SAFETY: the runtime is live.
        let context = unsafe { qjs::JS_NewContext(shared.runtime()) };
        assert!(!context.is_null(), "QuickJS context allocation failed");
        shared.realms.set(shared.realms.get() + 1);
        let helpers = prelude::evaluate(context);
        Self {
            state: Rc::new(RealmState {
                shared,
                context,
                host_any: UnsafeCell::new(HashMap::new()),
                jobs: Rc::new(RefCell::new(VecDeque::new())),
            }),
            // SAFETY: `evaluate` returns an owned object of this runtime.
            helpers: QjsObject(unsafe { Handle::from_owned(shared, helpers) }),
        }
    }

    pub(crate) fn shared(&self) -> SharedRuntime {
        self.state.shared
    }

    pub(crate) fn context(&self) -> *mut qjs::JSContext {
        self.state.context
    }

    /// Releases the host state, which roots the realm's objects, when the
    /// engine that owns the realm is dropped.
    pub(crate) fn close(&self) {
        let shared = self.shared();
        // SAFETY: called from the owning engine's `drop`, which has exclusive
        // access to the realm's host data.
        let host_any = unsafe { std::mem::take(&mut *self.state.host_any.get()) };
        drop(host_any);
        let jobs = std::mem::take(&mut *self.state.jobs.borrow_mut());
        drop(jobs);
        let realm = self.context();
        let (closed, open) = std::mem::take(&mut *shared.associations.borrow_mut())
            .into_iter()
            .partition::<Vec<_>, _>(|entry| entry.realm == realm);
        shared.associations.borrow_mut().extend(open);
        drop(closed);
        shared.retired.borrow_mut().push(self.context());
        shared.realms.set(shared.realms.get() - 1);
    }
}
