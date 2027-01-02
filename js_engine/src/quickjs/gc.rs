//! QuickJS classes that hold Rust data: cells, platform objects, and native
//! functions, with their tracing and finalization.

use std::any::Any;
use std::cell::{Cell, Ref, RefCell, RefMut};
use std::collections::VecDeque;
use std::ffi::{CStr, c_void};
use std::marker::PhantomData;
use std::ops::{Deref, DerefMut};
use std::ptr::NonNull;
use std::rc::Rc;

use rquickjs_sys as qjs;

use crate::ExecutionContext;
use crate::gc::{JsTypesGcExt, Trace};

use super::engine::{NativeCallable, QjsEngine, call_function};
use super::handle::Handle;
use super::prelude::Helper;
use super::runtime::{QjsRealm, SharedRuntime};
use super::trace::Tracer;
use super::types::{QjsObject, QjsTypes};

pub(crate) struct ClassIds {
    pub(crate) cell: qjs::JSClassID,
    pub(crate) platform: qjs::JSClassID,
    pub(crate) function: qjs::JSClassID,
}

pub(crate) fn register_classes(runtime: *mut qjs::JSRuntime) -> ClassIds {
    let register = |name: &CStr,
                    finalizer: qjs::JSClassFinalizer,
                    gc_mark: qjs::JSClassGCMark,
                    call: qjs::JSClassCall| {
        let mut id = 0;
        let definition = qjs::JSClassDef {
            class_name: name.as_ptr(),
            finalizer,
            gc_mark,
            call,
            exotic: std::ptr::null_mut(),
        };
        // SAFETY: the runtime is live, and QuickJS copies the definition.
        let status = unsafe {
            qjs::JS_NewClassID(runtime, &mut id);
            qjs::JS_NewClass(runtime, id, &definition)
        };
        assert_eq!(status, 0, "QuickJS class registration failed");
        id
    };
    ClassIds {
        cell: register(c"GcCell", Some(finalize_cell), Some(trace_cell), None),
        platform: register(
            c"Object",
            Some(finalize_platform),
            Some(trace_platform),
            None,
        ),
        function: register(
            c"Function",
            Some(finalize_function),
            Some(trace_function),
            Some(call_function),
        ),
    }
}

/// The pointer stored in an object of one of this module's classes.
fn opaque(value: qjs::JSValue) -> *mut c_void {
    let mut class = 0;
    // SAFETY: `value` is an object; QuickJS only reads its opaque slot.
    unsafe { qjs::JS_GetAnyOpaque(value, &mut class) }
}

/// Creates an object of `class` that owns `data`.
fn object_with_opaque(
    shared: SharedRuntime,
    context: *mut qjs::JSContext,
    prototype: qjs::JSValue,
    class: qjs::JSClassID,
    data: *mut c_void,
) -> Handle {
    // SAFETY: the context and prototype are live and `class` is registered.
    let object = unsafe { qjs::JS_NewObjectProtoClass(context, prototype, class) };
    // SAFETY: reads only the tag.
    assert!(
        unsafe { qjs::JS_IsObject(object) },
        "QuickJS object allocation failed"
    );
    // SAFETY: the object is new, so its slot is empty; the class finalizer
    // releases `data`.
    unsafe {
        qjs::JS_SetOpaque(object, data);
        Handle::from_owned(shared, object)
    }
}

// ── Cells ───────────────────────────────────────────────────────────────────

/// Type-erased operations of a [`CellBox`], at its start.
struct CellHeader {
    trace: unsafe fn(NonNull<CellHeader>, &mut Tracer),
    free: unsafe fn(NonNull<CellHeader>),
}

#[repr(C)]
struct CellBox<T> {
    header: CellHeader,
    value: RefCell<T>,
}

unsafe fn trace_cell_box<T: Trace>(header: NonNull<CellHeader>, tracer: &mut Tracer) {
    // SAFETY: `header` starts a live `CellBox<T>`, as paired in `QjsCell::new`.
    let cell = unsafe { header.cast::<CellBox<T>>().as_ref() };
    // Contents under a mutable borrow stay unreported and act as roots.
    if let Ok(value) = cell.value.try_borrow() {
        // SAFETY: the cell owns its contents and is traced once per pass.
        unsafe { value.trace(tracer) }
    }
}

unsafe fn free_cell_box<T>(header: NonNull<CellHeader>) {
    // SAFETY: called once, by the finalizer, for the `CellBox<T>` leaked in
    // `QjsCell::new`.
    drop(unsafe { Box::from_raw(header.cast::<CellBox<T>>().as_ptr()) });
}

unsafe extern "C" fn trace_cell(
    runtime: *mut qjs::JSRuntime,
    value: qjs::JSValue,
    mark: qjs::JS_MarkFunc,
) {
    let Some(header) = NonNull::new(opaque(value).cast::<CellHeader>()) else {
        return;
    };
    // SAFETY: the slot holds a live cell, and the tracer is built from this
    // callback's arguments.
    unsafe { (header.as_ref().trace)(header, &mut Tracer::new(runtime, mark)) }
}

unsafe extern "C" fn finalize_cell(_runtime: *mut qjs::JSRuntime, value: qjs::JSValue) {
    if let Some(header) = NonNull::new(opaque(value).cast::<CellHeader>()) {
        // SAFETY: QuickJS finalizes an object once.
        unsafe { (header.as_ref().free)(header) }
    }
}

/// A cell on the QuickJS heap.
///
/// The cell is its own heap object, so values shared between clones are owned
/// and reported once, by the cell.
pub struct QjsCell<T: 'static> {
    handle: Handle,
    cell: NonNull<CellBox<T>>,
    _value: PhantomData<T>,
}

impl<T: 'static> Clone for QjsCell<T> {
    fn clone(&self) -> Self {
        Self {
            handle: self.handle.clone(),
            cell: self.cell,
            _value: PhantomData,
        }
    }
}

impl<T: Trace + 'static> QjsCell<T> {
    pub(crate) fn new(engine: &QjsEngine, value: T) -> Self {
        let cell = NonNull::from(Box::leak(Box::new(CellBox {
            header: CellHeader {
                trace: trace_cell_box::<T>,
                free: free_cell_box::<T>,
            },
            value: RefCell::new(value),
        })));
        let shared = engine.shared();
        Self {
            handle: object_with_opaque(
                shared,
                engine.context(),
                qjs::JS_NULL,
                shared.cell_class,
                cell.as_ptr().cast(),
            ),
            cell,
            _value: PhantomData,
        }
    }
}

impl<T: 'static> QjsCell<T> {
    pub(crate) fn handle(&self) -> &Handle {
        &self.handle
    }

    fn value(&self) -> &RefCell<T> {
        // SAFETY: `handle` keeps the heap object alive, and its finalizer is
        // the only code that frees the box.
        unsafe { &self.cell.as_ref().value }
    }

    /// Immutably borrow the wrapped value.
    pub fn borrow<'a>(&'a self, _ec: &dyn ExecutionContext<QjsTypes>) -> Ref<'a, T> {
        self.value().borrow()
    }

    /// Mutably borrow the wrapped value.
    pub fn borrow_mut<'a>(&'a self, _ec: &mut dyn ExecutionContext<QjsTypes>) -> RefMut<'a, T> {
        self.value().borrow_mut()
    }

    /// Replace the wrapped value.
    ///
    /// The outgoing value is dropped after the borrow ends, because dropping
    /// handles can run finalizers.
    pub fn set(&self, value: T, _ec: &mut dyn ExecutionContext<QjsTypes>) {
        drop(self.value().replace(value));
    }

    /// Compare two cells for pointer equality.
    pub fn ptr_eq(&self, other: &Self) -> bool {
        self.cell == other.cell
    }
}

impl<T: Trace + Clone + 'static> QjsCell<T> {
    /// Clone the wrapped value.
    pub fn get(&self, _ec: &mut dyn ExecutionContext<QjsTypes>) -> T {
        self.value().borrow().clone()
    }

    /// Replace the wrapped value, returning the outgoing value.
    pub fn replace(&self, value: T, _ec: &mut dyn ExecutionContext<QjsTypes>) -> T {
        self.value().replace(value)
    }
}

impl<T: Trace + Clone + 'static> QjsCell<Option<T>> {
    /// Remove the wrapped value.
    pub fn take(&self, _ec: &mut dyn ExecutionContext<QjsTypes>) -> Option<T> {
        self.value().take()
    }
}

impl<T: Trace + Clone + 'static> QjsCell<Vec<T>> {
    /// Remove every element.
    pub fn take_all(&self, _ec: &mut dyn ExecutionContext<QjsTypes>) -> Vec<T> {
        self.value().take()
    }

    /// Remove the last element.
    pub fn pop(&self, _ec: &mut dyn ExecutionContext<QjsTypes>) -> Option<T> {
        self.value().borrow_mut().pop()
    }

    /// Remove the element at `index`.
    pub fn remove(&self, index: usize, _ec: &mut dyn ExecutionContext<QjsTypes>) -> T {
        self.value().borrow_mut().remove(index)
    }
}

impl<T: Trace + Clone + 'static> QjsCell<VecDeque<T>> {
    /// Remove every element.
    pub fn take_all(&self, _ec: &mut dyn ExecutionContext<QjsTypes>) -> VecDeque<T> {
        self.value().take()
    }

    /// Remove the first element.
    pub fn pop_front(&self, _ec: &mut dyn ExecutionContext<QjsTypes>) -> Option<T> {
        self.value().borrow_mut().pop_front()
    }

    /// Remove the last element.
    pub fn pop_back(&self, _ec: &mut dyn ExecutionContext<QjsTypes>) -> Option<T> {
        self.value().borrow_mut().pop_back()
    }
}

/// See [`crate::gc::gc_cell_new`].
pub(crate) fn cell_new<T: Trace + 'static>(
    value: T,
    ec: &mut dyn ExecutionContext<QjsTypes>,
) -> QjsCell<T> {
    QjsCell::new(engine_of(ec), value)
}

/// See [`crate::gc::associate_existing_object`].
pub(crate) fn associate_existing_object<D: Trace + 'static>(
    ec: &mut dyn ExecutionContext<QjsTypes>,
    object: &QjsObject,
    data: D,
) {
    engine_of(ec).associate_existing_object(object, Box::new(TracedData::new(data)));
}

// ── Platform objects ────────────────────────────────────────────────────────

type TraceAny = unsafe fn(&dyn Any, &mut Tracer);

/// Platform data paired with the trace of its concrete type.
pub(crate) struct TracedData {
    data: Box<dyn Any>,
    trace: TraceAny,
}

impl TracedData {
    pub(crate) fn new<D: Trace + 'static>(data: D) -> Self {
        unsafe fn trace<D: Trace + 'static>(data: &dyn Any, tracer: &mut Tracer) {
            let Some(data) = data.downcast_ref::<D>() else {
                crate::fatal_invariant!("QuickJS platform data type mismatch during tracing");
            };
            // SAFETY: the owning object is traced once per pass.
            unsafe { data.trace(tracer) }
        }
        Self {
            data: Box::new(data),
            trace: trace::<D>,
        }
    }

    /// Data whose references, if any, act as roots.
    fn untraced(data: Box<dyn Any>) -> Self {
        Self {
            data,
            trace: |_, _| {},
        }
    }
}

type OnCollect = Box<dyn FnOnce()>;

/// The object a weak reflector refers to, cleared when it is finalized.
type WeakSlot = Rc<Cell<Option<qjs::JSValue>>>;

pub(crate) struct Platform {
    data: RefCell<Box<dyn Any>>,
    trace: TraceAny,
    weak: RefCell<Option<WeakSlot>>,
    on_collect: RefCell<Vec<OnCollect>>,
}

/// Shared borrow of an object's platform data.
pub struct PlatformData<'a> {
    // Declared before `_holder` so the borrow ends before the holder is
    // released.
    data: Ref<'a, dyn Any>,
    _holder: QjsObject,
}

impl Deref for PlatformData<'_> {
    type Target = dyn Any;

    fn deref(&self) -> &dyn Any {
        &*self.data
    }
}

/// Exclusive borrow of an object's platform data.
pub struct PlatformDataMut<'a> {
    // Declared before `_holder` so the borrow ends before the holder is
    // released.
    data: RefMut<'a, dyn Any>,
    _holder: QjsObject,
}

impl Deref for PlatformDataMut<'_> {
    type Target = dyn Any;

    fn deref(&self) -> &dyn Any {
        &*self.data
    }
}

impl DerefMut for PlatformDataMut<'_> {
    fn deref_mut(&mut self) -> &mut dyn Any {
        &mut *self.data
    }
}

/// The object that carries the platform data of `object`: itself, or the
/// holder associated with an object the engine created.
fn holder_of(object: &QjsObject) -> Option<(&Platform, QjsObject)> {
    let holder = if platform_of(object).is_some() {
        object.clone()
    } else {
        object.0.shared().associated(object)?
    };
    let platform: *const Platform = platform_of(&holder)?;
    // SAFETY: the returned handle keeps the platform alive, and both callers
    // store it in the guard that borrows the platform.
    Some((unsafe { &*platform }, holder))
}

/// The data of a raw platform object.
///
/// # Safety
///
/// `object` must be a platform object that is live for `'a`.
pub(crate) unsafe fn raw_platform_data<'a>(object: qjs::JSValue) -> Option<Ref<'a, dyn Any>> {
    // SAFETY: guaranteed by the caller.
    let platform = unsafe { opaque(object).cast::<Platform>().as_ref() }?;
    Some(Ref::map(platform.data.borrow(), |data| &**data))
}

pub(crate) fn borrow_platform(object: &QjsObject) -> Option<PlatformData<'_>> {
    let (platform, holder) = holder_of(object)?;
    Some(PlatformData {
        data: Ref::map(platform.data.borrow(), |data| &**data),
        _holder: holder,
    })
}

pub(crate) fn borrow_platform_mut(object: &QjsObject) -> Option<PlatformDataMut<'_>> {
    let (platform, holder) = holder_of(object)?;
    Some(PlatformDataMut {
        data: RefMut::map(platform.data.borrow_mut(), |data| &mut **data),
        _holder: holder,
    })
}

unsafe extern "C" fn trace_platform(
    runtime: *mut qjs::JSRuntime,
    value: qjs::JSValue,
    mark: qjs::JS_MarkFunc,
) {
    let Some(platform) = NonNull::new(opaque(value).cast::<Platform>()) else {
        return;
    };
    // SAFETY: the slot holds a live `Platform` until the finalizer runs.
    let platform = unsafe { platform.as_ref() };
    // Data under a mutable borrow stays unreported and acts as a root.
    if let Ok(data) = platform.data.try_borrow() {
        // SAFETY: `trace` was paired with the data's type, and the tracer is
        // built from this callback's arguments.
        unsafe { (platform.trace)(&**data, &mut Tracer::new(runtime, mark)) }
    }
}

unsafe extern "C" fn finalize_platform(_runtime: *mut qjs::JSRuntime, value: qjs::JSValue) {
    let Some(platform) = NonNull::new(opaque(value).cast::<Platform>()) else {
        return;
    };
    // SAFETY: QuickJS finalizes an object once, and the slot holds the box
    // leaked by `create_platform`.
    let platform = unsafe { Box::from_raw(platform.as_ptr()) };
    if let Some(slot) = platform.weak.take() {
        slot.set(None);
    }
    for on_collect in platform.on_collect.take() {
        on_collect();
    }
}

pub(crate) fn create_platform(
    engine: &QjsEngine,
    prototype: qjs::JSValue,
    data: Box<dyn Any>,
) -> QjsObject {
    let TracedData { data, trace } = match data.downcast::<TracedData>() {
        Ok(traced) => *traced,
        Err(data) => TracedData::untraced(data),
    };
    let platform = Box::new(Platform {
        data: RefCell::new(data),
        trace,
        weak: RefCell::new(None),
        on_collect: RefCell::new(Vec::new()),
    });
    let shared = engine.shared();
    QjsObject(object_with_opaque(
        shared,
        engine.context(),
        prototype,
        shared.platform_class,
        Box::into_raw(platform).cast(),
    ))
}

/// The platform data of `object`, if it is a platform object.
pub(crate) fn platform_of(object: &QjsObject) -> Option<&Platform> {
    let class = object.0.shared().platform_class;
    // SAFETY: a non-null slot of this class holds a `Platform` that lives
    // until the object is finalized, which `object` prevents.
    unsafe {
        qjs::JS_GetOpaque(object.0.raw(), class)
            .cast::<Platform>()
            .as_ref()
    }
}

// ── Native functions ────────────────────────────────────────────────────────

pub(crate) struct NativeFunction {
    pub(crate) realm: QjsRealm,
    pub(crate) callable: Box<dyn NativeCallable>,
}

unsafe extern "C" fn trace_function(
    runtime: *mut qjs::JSRuntime,
    value: qjs::JSValue,
    mark: qjs::JS_MarkFunc,
) {
    let Some(function) = NonNull::new(opaque(value).cast::<NativeFunction>()) else {
        return;
    };
    // SAFETY: the slot holds a live `NativeFunction` until the finalizer runs,
    // and the tracer is built from this callback's arguments.
    unsafe {
        let function = function.as_ref();
        let mut tracer = Tracer::new(runtime, mark);
        tracer.mark(&function.realm.helpers.0);
        function.callable.trace(&mut tracer);
    }
}

unsafe extern "C" fn finalize_function(_runtime: *mut qjs::JSRuntime, value: qjs::JSValue) {
    if let Some(function) = NonNull::new(opaque(value).cast::<NativeFunction>()) {
        // SAFETY: QuickJS finalizes an object once, and the slot holds the box
        // leaked by `create_function`.
        drop(unsafe { Box::from_raw(function.as_ptr()) });
    }
}

pub(crate) fn create_function(
    engine: &QjsEngine,
    prototype: qjs::JSValue,
    callable: Box<dyn NativeCallable>,
) -> QjsObject {
    let function = Box::new(NativeFunction {
        realm: engine.realm.clone(),
        callable,
    });
    let shared = engine.shared();
    QjsObject(object_with_opaque(
        shared,
        engine.context(),
        prototype,
        shared.function_class,
        Box::into_raw(function).cast(),
    ))
}

/// The native function stored in `value`, if it is one.
///
/// # Safety
///
/// `value` must be live for `'a`.
pub(crate) unsafe fn native_function_of<'a>(
    value: qjs::JSValue,
    class: qjs::JSClassID,
) -> Option<&'a NativeFunction> {
    // SAFETY: a non-null slot of this class holds a `NativeFunction` that
    // lives until the object is finalized.
    unsafe {
        qjs::JS_GetOpaque(value, class)
            .cast::<NativeFunction>()
            .as_ref()
    }
}

// ── Reflectors ──────────────────────────────────────────────────────────────

/// A weak reference from Rust data to its JS object.
#[derive(Clone)]
pub struct QjsReflector(Reflector);

#[derive(Clone)]
enum Reflector {
    /// A platform object, whose finalizer clears the slot.
    Platform {
        shared: SharedRuntime,
        slot: WeakSlot,
    },
    /// A `WeakRef` to an object the engine created.
    WeakRef(QjsObject),
}

// SAFETY: the slot is weak; the `WeakRef` object is one owned reference.
unsafe impl Trace for QjsReflector {
    unsafe fn trace(&self, tracer: &mut Tracer) {
        if let Reflector::WeakRef(object) = &self.0 {
            tracer.mark(&object.0);
        }
    }
}

pub(crate) fn engine_of(context: &mut dyn ExecutionContext<QjsTypes>) -> &mut QjsEngine {
    context
        .as_any_mut()
        .downcast_mut()
        .expect("the execution context is a QuickJS engine")
}

impl JsTypesGcExt for QjsTypes {
    type Reflector = QjsReflector;
    type Context = QjsEngine;

    fn create_reflector(
        context: &mut dyn ExecutionContext<Self>,
        object: &QjsObject,
    ) -> QjsReflector {
        if let Some(platform) = platform_of(object) {
            let slot = platform
                .weak
                .borrow_mut()
                .get_or_insert_with(|| Rc::new(Cell::new(Some(object.0.raw()))))
                .clone();
            return QjsReflector(Reflector::Platform {
                shared: object.0.shared(),
                slot,
            });
        }
        let engine = engine_of(context);
        let weak = engine
            .call_helper(Helper::CreateWeakRef, &[object.0.raw()])
            .expect("a WeakRef can be created for any object");
        QjsReflector(Reflector::WeakRef(QjsObject(weak.0)))
    }

    fn create_reflector_with_finalizer(
        context: &mut dyn ExecutionContext<Self>,
        object: &QjsObject,
        on_collect: Box<dyn FnOnce() + 'static>,
    ) -> QjsReflector {
        platform_of(object)
            .expect("only platform objects report their collection")
            .on_collect
            .borrow_mut()
            .push(on_collect);
        Self::create_reflector(context, object)
    }

    fn upgrade_reflector(
        context: &mut dyn ExecutionContext<Self>,
        reflector: &QjsReflector,
    ) -> Option<QjsObject> {
        match &reflector.0 {
            // SAFETY: the finalizer clears the slot before the object is
            // freed, so a present value is live; `context` keeps its runtime
            // alive.
            Reflector::Platform { shared, slot } => slot
                .get()
                .map(|value| QjsObject(unsafe { Handle::from_borrowed(*shared, value) })),
            Reflector::WeakRef(weak) => {
                let target = engine_of(context)
                    .call_helper(Helper::DerefWeakRef, &[weak.0.raw()])
                    .expect("WeakRef.prototype.deref does not throw");
                target.is_object().then(|| QjsObject(target.0))
            }
        }
    }
}
