//! `QjsEngine` — the QuickJS implementation of `JsEngine` and
//! `ExecutionContext` for one realm.

use std::any::{Any, TypeId};
use std::cell::RefCell;
use std::collections::VecDeque;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::rc::Rc;

use rquickjs_sys as qjs;

use crate::engine::{BuiltinFunction, MapEntries};
use crate::gc::{PlatformData, PlatformDataMut, Trace};
use crate::{
    Completion, EcmascriptHost, ExecutionContext, HostHooks, IntegrityLevel, IteratorKind,
    IteratorRecord, JsEngine, JsTypes, JsTypesWithRealm, Numeric, PreferredType, PromiseCapability,
    PromiseResolvers, PromiseState, PropertyDescriptor, RealmIntrinsics, RealmJob,
    SharedMemoryOrder, TypedArrayElementType,
};

use super::gc;
use super::handle::{AtomHandle, Handle};
use super::prelude::{self, Helper};
use super::runtime::{QjsRealm, SharedRuntime};
use super::trace::Tracer;
use super::types::{
    QjsBigInt, QjsObject, QjsPropertyKey, QjsString, QjsSymbol, QjsTypes, QjsValue,
};

/// The execution context of one realm.
pub struct QjsEngine {
    pub(crate) realm: QjsRealm,
    /// Whether dropping this engine closes the realm. The engine lent to a
    /// native callback does not own its realm.
    owns_realm: bool,
}

impl Drop for QjsEngine {
    fn drop(&mut self) {
        if self.owns_realm {
            self.realm.close();
        }
    }
}

/// A handle that queues a microtask in one realm without an execution context.
///
/// <https://html.spec.whatwg.org/#queue-a-microtask>
#[derive(Clone)]
pub struct QjsRealmJobQueue {
    jobs: Rc<RefCell<VecDeque<RealmJob<QjsTypes>>>>,
}

impl QjsRealmJobQueue {
    pub fn queue(&self, job: RealmJob<QjsTypes>) {
        self.jobs.borrow_mut().push_back(job);
    }
}

// ── Native functions ────────────────────────────────────────────────────────

/// A Rust function callable from script.
pub(crate) trait NativeCallable {
    /// For a construct call, `this` is the new target.
    fn call(
        &self,
        args: &[QjsValue],
        this: QjsValue,
        ec: &mut dyn ExecutionContext<QjsTypes>,
    ) -> Completion<QjsValue, QjsTypes>;

    /// Reports the references the function captures.
    fn trace(&self, tracer: &mut Tracer);
}

struct StaticFunction(BuiltinFunction<QjsTypes>);

impl NativeCallable for StaticFunction {
    fn call(
        &self,
        args: &[QjsValue],
        this: QjsValue,
        ec: &mut dyn ExecutionContext<QjsTypes>,
    ) -> Completion<QjsValue, QjsTypes> {
        (self.0)(args, this, ec)
    }

    fn trace(&self, _tracer: &mut Tracer) {}
}

/// A closure, whose captured references act as roots.
struct ClosureFunction(crate::engine::BuiltinClosure<QjsTypes>);

impl NativeCallable for ClosureFunction {
    fn call(
        &self,
        args: &[QjsValue],
        this: QjsValue,
        ec: &mut dyn ExecutionContext<QjsTypes>,
    ) -> Completion<QjsValue, QjsTypes> {
        (self.0)(args, this, ec)
    }

    fn trace(&self, _tracer: &mut Tracer) {}
}

type CapturingFunction<T, C> = fn(
    &[<T as JsTypes>::JsValue],
    <T as JsTypes>::JsValue,
    &C,
    &mut dyn ExecutionContext<T>,
) -> Completion<<T as JsTypes>::JsValue, T>;

struct FunctionWithCaptures<C> {
    captures: C,
    behaviour: CapturingFunction<QjsTypes, C>,
}

impl<C: Trace + 'static> NativeCallable for FunctionWithCaptures<C> {
    fn call(
        &self,
        args: &[QjsValue],
        this: QjsValue,
        ec: &mut dyn ExecutionContext<QjsTypes>,
    ) -> Completion<QjsValue, QjsTypes> {
        (self.behaviour)(args, this, &self.captures, ec)
    }

    fn trace(&self, tracer: &mut Tracer) {
        // SAFETY: the function object owns its captures and is traced once per
        // pass.
        unsafe { self.captures.trace(tracer) }
    }
}

/// The `call` hook of the native function class.
pub(crate) unsafe extern "C" fn call_function(
    context: *mut qjs::JSContext,
    function: qjs::JSValue,
    this: qjs::JSValue,
    argc: i32,
    argv: *mut qjs::JSValue,
    _flags: i32,
) -> qjs::JSValue {
    let mut class = 0;
    // SAFETY: QuickJS passes the called function object, live for the call and
    // of the class this hook is registered for.
    let native = unsafe {
        qjs::JS_GetAnyOpaque(function, &mut class);
        gc::native_function_of(function, class)
    };
    let Some(native) = native else {
        crate::fatal_invariant!("QuickJS native function without a callable");
    };
    let mut engine = QjsEngine::lent(native.realm.clone());
    let shared = engine.shared();
    // SAFETY: the handle keeps the function, and so `native`, alive if the
    // callee drops every other reference to it. Arguments are live for the
    // call, and `argv` holds `argc` of them.
    let (keep_alive, this, args) = unsafe {
        let args = if argc > 0 {
            std::slice::from_raw_parts(argv, argc as usize)
        } else {
            &[]
        };
        (
            Handle::from_borrowed(shared, function),
            QjsValue(Handle::from_borrowed(shared, this)),
            args.iter()
                .map(|arg| QjsValue(Handle::from_borrowed(shared, *arg)))
                .collect::<Vec<_>>(),
        )
    };
    // Unwinding must not reach QuickJS's frames. The callable is not used by
    // the panicking call again, and interior state is guarded by `RefCell`.
    let result = catch_unwind(AssertUnwindSafe(|| {
        native.callable.call(&args, this, &mut engine)
    }))
    .unwrap_or_else(|_| Err(engine.new_type_error("Rust panic in native callback")));
    drop(keep_alive);
    match result {
        Ok(value) => value.0.to_owned_raw(),
        // SAFETY: the context is live, and `JS_Throw` takes over the reference.
        Err(error) => unsafe { qjs::JS_Throw(context, error.0.to_owned_raw()) },
    }
}

/// Create a built-in function whose captures are traced.
///
/// Generic over `T` so generic Web IDL code can call it; `T` is always
/// [`QjsTypes`] in a QuickJS build.
pub fn create_builtin_fn_with_captures<T, C>(
    ec: &mut dyn ExecutionContext<T>,
    captures: C,
    behaviour: CapturingFunction<T, C>,
    length: u32,
    name: T::PropertyKey,
    is_constructor: bool,
) -> T::Function
where
    T: JsTypes + JsTypesWithRealm,
    C: Trace + 'static,
{
    assert_eq!(
        TypeId::of::<T>(),
        TypeId::of::<QjsTypes>(),
        "create_builtin_fn_with_captures instantiated with a non-QuickJS execution context"
    );
    // SAFETY: `T` is `QjsTypes`, as asserted, so both function pointer types
    // are the same type.
    let behaviour = unsafe {
        std::mem::transmute::<CapturingFunction<T, C>, CapturingFunction<QjsTypes, C>>(behaviour)
    };
    let name = (&name as &dyn Any)
        .downcast_ref::<QjsPropertyKey>()
        .expect("the property key is a QuickJS property key")
        .clone();
    let engine = ec
        .as_any_mut()
        .downcast_mut::<QjsEngine>()
        .expect("the execution context is a QuickJS engine");
    let function = engine.create_native_function(
        Box::new(FunctionWithCaptures {
            captures,
            behaviour,
        }),
        length,
        &name,
        is_constructor,
    );
    (&function as &dyn Any)
        .downcast_ref::<T::Function>()
        .expect("the function type is a QuickJS object")
        .clone()
}

/// A job queued behind the promise jobs already in the QuickJS job queue.
struct QueuedJob(RefCell<Option<(QjsRealm, RealmJob<QjsTypes>)>>);

unsafe extern "C" fn run_queued_job(
    _context: *mut qjs::JSContext,
    _argc: i32,
    argv: *mut qjs::JSValue,
) -> qjs::JSValue {
    // SAFETY: the job is queued with one argument, its platform object, which
    // the queue keeps alive while the job runs.
    let holder = unsafe { *argv };
    // SAFETY: as above.
    let job = unsafe { gc::raw_platform_data(holder) }
        .and_then(|data| data.downcast_ref::<QueuedJob>()?.0.take());
    if let Some((realm, job)) = job {
        job(&mut QjsEngine::lent(realm));
    }
    qjs::JS_UNDEFINED
}

// ── Engine construction and FFI helpers ─────────────────────────────────────

impl Default for QjsEngine {
    fn default() -> Self {
        Self::new()
    }
}

/// `value` modulo 2^32, as an unsigned integer.
fn modulo_u32(value: f64) -> u32 {
    if !value.is_finite() {
        return 0;
    }
    value.trunc().rem_euclid(4_294_967_296.0) as u32
}

fn element_kind(element_type: TypedArrayElementType) -> (i32, usize) {
    match element_type {
        TypedArrayElementType::Uint8Clamped => (0, 1),
        TypedArrayElementType::Int8 => (1, 1),
        TypedArrayElementType::Uint8 => (2, 1),
        TypedArrayElementType::Int16 => (3, 2),
        TypedArrayElementType::Uint16 => (4, 2),
        TypedArrayElementType::Int32 => (5, 4),
        TypedArrayElementType::Uint32 => (6, 4),
        TypedArrayElementType::BigInt64 => (7, 8),
        TypedArrayElementType::BigUint64 => (8, 8),
        TypedArrayElementType::Float16 => (9, 2),
        TypedArrayElementType::Float32 => (10, 4),
        TypedArrayElementType::Float64 => (11, 8),
    }
}

impl QjsEngine {
    /// Create an engine with its own heap and one realm.
    pub fn new() -> Self {
        Self {
            realm: QjsRealm::new(SharedRuntime::new()),
            owns_realm: true,
        }
    }

    /// Create a realm on this engine's heap.
    pub fn new_child_realm(&self) -> Self {
        Self {
            realm: QjsRealm::new(self.shared()),
            owns_realm: true,
        }
    }

    fn lent(realm: QjsRealm) -> Self {
        Self {
            realm,
            owns_realm: false,
        }
    }

    pub fn realm_job_queue(&self) -> QjsRealmJobQueue {
        QjsRealmJobQueue {
            jobs: Rc::clone(&self.realm.state.jobs),
        }
    }

    /// Attach traced platform data to an object the engine created, such as
    /// the realm's global object.
    pub(crate) fn associate_existing_object(&mut self, object: &QjsObject, data: Box<dyn Any>) {
        let holder = gc::create_platform(self, qjs::JS_NULL, data);
        self.shared().associate(&self.realm, object, holder);
    }

    /// Create a built-in function from a closure, whose captured references
    /// act as roots.
    pub fn create_builtin_fn(
        &mut self,
        behaviour: crate::engine::BuiltinClosure<QjsTypes>,
        length: u32,
        name: QjsPropertyKey,
    ) -> QjsObject {
        self.create_builtin_function(behaviour, length, name, false)
    }

    /// Constructable variant of [`Self::create_builtin_fn`].
    pub fn create_builtin_function(
        &mut self,
        behaviour: crate::engine::BuiltinClosure<QjsTypes>,
        length: u32,
        name: QjsPropertyKey,
        is_constructor: bool,
    ) -> QjsObject {
        self.create_native_function(
            Box::new(ClosureFunction(behaviour)),
            length,
            &name,
            is_constructor,
        )
    }

    pub(crate) fn shared(&self) -> SharedRuntime {
        self.realm.shared()
    }

    pub(crate) fn context(&self) -> *mut qjs::JSContext {
        self.realm.context()
    }

    /// Takes over an owned value.
    fn adopt(&self, value: qjs::JSValue) -> QjsValue {
        // SAFETY: callers pass values this engine's context just returned,
        // which they own.
        QjsValue(unsafe { Handle::from_owned(self.shared(), value) })
    }

    /// Takes the pending exception.
    fn exception(&self) -> QjsValue {
        // SAFETY: the context is live; the returned value is owned.
        self.adopt(unsafe { qjs::JS_GetException(self.context()) })
    }

    fn complete(&self, value: qjs::JSValue) -> Completion<QjsValue, QjsTypes> {
        // SAFETY: reads only the tag.
        if unsafe { qjs::JS_IsException(value) } {
            Err(self.exception())
        } else {
            Ok(self.adopt(value))
        }
    }

    /// Converts a status that is negative after an exception.
    fn complete_status(&self, status: i32) -> Completion<bool, QjsTypes> {
        if status < 0 {
            Err(self.exception())
        } else {
            Ok(status != 0)
        }
    }

    fn complete_object(&mut self, value: qjs::JSValue) -> Completion<QjsObject, QjsTypes> {
        let value = self.complete(value)?;
        self.expect_object(value)
    }

    fn expect_object(&mut self, value: QjsValue) -> Completion<QjsObject, QjsTypes> {
        if value.is_object() {
            Ok(QjsObject(value.0))
        } else {
            Err(self.new_type_error("value is not an object"))
        }
    }

    pub(crate) fn call_helper(
        &self,
        helper: Helper,
        args: &[qjs::JSValue],
    ) -> Completion<QjsValue, QjsTypes> {
        // SAFETY: the realm owns its context and helpers, and callers pass
        // values held by handles.
        let result =
            unsafe { prelude::call_raw(self.context(), self.realm.helpers.0.raw(), helper, args) };
        match result {
            Ok(value) => Ok(self.adopt(value)),
            Err(error) => Err(self.adopt(error)),
        }
    }

    fn helper_object(
        &mut self,
        helper: Helper,
        args: &[qjs::JSValue],
    ) -> Completion<QjsObject, QjsTypes> {
        let value = self.call_helper(helper, args)?;
        self.expect_object(value)
    }

    fn helper_bool(&self, helper: Helper, args: &[qjs::JSValue]) -> Completion<bool, QjsTypes> {
        let value = self.call_helper(helper, args)?;
        Ok(QjsTypes::value_as_bool(&value).expect("the helper returns a boolean"))
    }

    fn helper_number(&self, helper: Helper, args: &[qjs::JSValue]) -> Completion<f64, QjsTypes> {
        let value = self.call_helper(helper, args)?;
        Ok(QjsTypes::value_as_number(&value).expect("the helper returns a number"))
    }

    /// Reads element `index` of an array returned by a helper.
    fn element(&self, array: &QjsObject, index: u32) -> QjsValue {
        // SAFETY: the array is live.
        self.adopt(unsafe { qjs::JS_GetPropertyUint32(self.context(), array.0.raw(), index) })
    }

    fn array_length(&self, array: &QjsObject) -> u32 {
        let mut length = 0;
        // SAFETY: the array is live.
        let status = unsafe { qjs::JS_GetLength(self.context(), array.0.raw(), &mut length) };
        assert_eq!(status, 0, "an array has a length");
        length as u32
    }

    fn elements(&self, array: &QjsObject) -> Vec<QjsValue> {
        (0..self.array_length(array))
            .map(|index| self.element(array, index))
            .collect()
    }

    fn atom_key(&self, atom: qjs::JSAtom) -> QjsPropertyKey {
        // SAFETY: callers pass an atom they own.
        QjsPropertyKey(unsafe { AtomHandle::from_owned(self.shared(), atom) })
    }

    fn string_value(&self, text: &str) -> QjsString {
        // SAFETY: the buffer holds `text.len()` bytes, which QuickJS copies.
        let value =
            unsafe { qjs::JS_NewStringLen(self.context(), text.as_ptr().cast(), text.len() as _) };
        QjsString(self.complete(value).expect("a string can be allocated").0)
    }

    fn create_native_function(
        &mut self,
        callable: Box<dyn NativeCallable>,
        length: u32,
        name: &QjsPropertyKey,
        is_constructor: bool,
    ) -> QjsObject {
        // SAFETY: the context is live; the prototype is owned.
        let prototype = self.adopt(unsafe { qjs::JS_GetFunctionProto(self.context()) });
        let function = gc::create_function(self, prototype.0.raw(), callable);
        let name = if self.property_key_is_symbol(name) {
            self.string_value("")
        } else {
            QjsString(self.value_from_property_key(name.clone()).0)
        };
        let context = self.context();
        // SAFETY: the function is live, and the defined values are moved in.
        unsafe {
            qjs::JS_SetConstructorBit(context, function.0.raw(), is_constructor);
            for (key, value) in [
                (c"length", qjs::JS_NewFloat64(f64::from(length))),
                (c"name", name.0.to_owned_raw()),
            ] {
                let status = qjs::JS_DefinePropertyValueStr(
                    context,
                    function.0.raw(),
                    key.as_ptr(),
                    value,
                    qjs::JS_PROP_CONFIGURABLE as i32,
                );
                assert_eq!(status, 1, "native function property definition failed");
            }
        }
        function
    }

    fn new_error(&self, kind: i32, message: &str) -> QjsValue {
        let message = self.string_value(message);
        // SAFETY: builds an unboxed integer.
        let kind = qjs::JS_MKVAL(qjs::JS_TAG_INT, kind);
        self.call_helper(Helper::NewError, &[kind, message.0.raw()])
            .unwrap_or_else(|error| error)
    }

    /// The bytes of an attached buffer.
    fn buffer_bytes(&self, buffer: &QjsObject) -> Option<&[u8]> {
        let mut length = 0;
        // SAFETY: the buffer is live. A null result leaves a pending
        // exception, which is discarded. The bytes stay in place until script
        // or another engine operation runs, which the borrow of `self`
        // prevents for engine operations taking `&mut self`.
        unsafe {
            let data = qjs::JS_GetArrayBuffer(self.context(), &mut length, buffer.0.raw());
            if data.is_null() {
                drop(self.exception());
                return None;
            }
            Some(std::slice::from_raw_parts(data, length as usize))
        }
    }

    fn write_buffer(
        &mut self,
        buffer: &QjsObject,
        offset: u64,
        bytes: &[u8],
    ) -> Completion<(), QjsTypes> {
        let mut length = 0;
        // SAFETY: the buffer is live.
        let data = unsafe { qjs::JS_GetArrayBuffer(self.context(), &mut length, buffer.0.raw()) };
        if data.is_null() {
            return Err(self.exception());
        }
        // SAFETY: the buffer is live, and the call only reads its flags.
        if unsafe { qjs::JS_IsImmutableArrayBuffer(buffer.0.raw()) } == 1 {
            return Err(self.new_type_error("ArrayBuffer is immutable"));
        }
        let end = offset.checked_add(bytes.len() as u64);
        if end.is_none_or(|end| end > length) {
            return Err(self.new_range_error("write is outside the bounds of the buffer"));
        }
        // SAFETY: `offset + bytes.len()` is within the buffer, as checked, and
        // `bytes` is a Rust slice that does not alias script memory.
        unsafe {
            std::ptr::copy_nonoverlapping(bytes.as_ptr(), data.add(offset as usize), bytes.len());
        }
        Ok(())
    }

    fn view_bytes(&self, buffer: &QjsObject, offset: f64, length: f64) -> Vec<u8> {
        let (offset, length) = (offset as usize, length as usize);
        self.buffer_bytes(buffer)
            .and_then(|bytes| bytes.get(offset..offset.checked_add(length)?))
            .map(<[u8]>::to_vec)
            .unwrap_or_default()
    }

    fn number(&self, value: f64) -> QjsValue {
        self.adopt(qjs::JS_NewFloat64(value))
    }

    fn property_boolean(
        &mut self,
        object: &QjsObject,
        name: &str,
    ) -> Completion<Option<bool>, QjsTypes> {
        let key = self.property_key_from_str(name);
        if !self.has_property(object.clone(), key.clone())? {
            return Ok(None);
        }
        let value = ExecutionContext::get(self, object.clone(), key)?;
        Ok(Some(self.to_boolean(&value)))
    }

    fn accessor_field(
        &mut self,
        object: &QjsObject,
        name: &str,
    ) -> Completion<Option<QjsObject>, QjsTypes> {
        let value = EcmascriptHost::get(self, object, name)?;
        if QjsTypes::value_is_undefined(&value) {
            return Ok(None);
        }
        if !self.is_callable(&value) {
            return Err(self.new_type_error("accessor must be callable or undefined"));
        }
        Ok(Some(QjsObject(value.0)))
    }

    fn iterator_from_method(
        &mut self,
        object: &QjsValue,
        method: &QjsObject,
    ) -> Completion<IteratorRecord<QjsTypes>, QjsTypes> {
        let iterator = EcmascriptHost::call(self, method, object, &[])?;
        let iterator = self.expect_object(iterator)?;
        let next = EcmascriptHost::get(self, &iterator, "next")?;
        if !self.is_callable(&next) {
            return Err(self.new_type_error("iterator next method is not a function"));
        }
        Ok(IteratorRecord {
            iterator,
            next_method: QjsObject(next.0),
            done: false,
        })
    }

    fn run_pending_jobs(&mut self) {
        let runtime = self.shared().runtime();
        loop {
            let mut context = std::ptr::null_mut();
            // SAFETY: the runtime is live. Contexts of queued jobs are kept
            // alive by their realm or by the retired list.
            let status = unsafe { qjs::JS_ExecutePendingJob(runtime, &mut context) };
            if status == 0 {
                break;
            }
            if status < 0 {
                let error = self.exception();
                self.report_exception(error);
            }
        }
        self.shared().jobs_drained();
    }
}

impl EcmascriptHost<QjsTypes> for QjsEngine {
    fn get(&mut self, object: &QjsObject, property: &str) -> Completion<QjsValue, QjsTypes> {
        let key = self.property_key_from_str(property);
        ExecutionContext::get(self, object.clone(), key)
    }

    fn is_callable(&self, value: &QjsValue) -> bool {
        // SAFETY: the value is live, and the call only reads its class.
        unsafe { qjs::JS_IsFunction(self.context(), value.0.raw()) }
    }

    fn call(
        &mut self,
        callable: &QjsObject,
        this_arg: &QjsValue,
        args: &[QjsValue],
    ) -> Completion<QjsValue, QjsTypes> {
        let args: Vec<_> = args.iter().map(|arg| arg.0.raw()).collect();
        // SAFETY: every value is held by the caller, and QuickJS does not
        // write through `argv`.
        let result = unsafe {
            qjs::JS_Call(
                self.context(),
                callable.0.raw(),
                this_arg.0.raw(),
                args.len() as i32,
                args.as_ptr().cast_mut(),
            )
        };
        self.complete(result)
    }

    fn perform_a_microtask_checkpoint(&mut self) -> Completion<(), QjsTypes> {
        loop {
            let jobs = std::mem::take(&mut *self.realm.state.jobs.borrow_mut());
            for job in jobs {
                job(self);
            }
            self.run_pending_jobs();
            if self.realm.state.jobs.borrow().is_empty() {
                return Ok(());
            }
        }
    }

    fn report_exception(&mut self, error: QjsValue) {
        let message = self
            .to_rust_string(error)
            .unwrap_or_else(|_| String::from("unknown error"));
        log::error!("uncaught callback error: {message}");
    }

    fn gc(&mut self) {
        // SAFETY: the runtime is live, and this engine keeps its realm open.
        unsafe { qjs::JS_RunGC(self.shared().runtime()) }
    }

    fn value_undefined(&mut self) -> QjsValue {
        self.adopt(qjs::JS_UNDEFINED)
    }
    fn value_null(&mut self) -> QjsValue {
        self.adopt(qjs::JS_NULL)
    }
    fn value_from_bool(&mut self, value: bool) -> QjsValue {
        self.adopt(if value { qjs::JS_TRUE } else { qjs::JS_FALSE })
    }
    fn value_from_number(&mut self, value: f64) -> QjsValue {
        self.number(value)
    }
    fn value_from_string(&mut self, string: QjsString) -> QjsValue {
        QjsValue(string.0)
    }
    fn js_string_from_str(&self, text: &str) -> QjsString {
        self.string_value(text)
    }
    fn js_string_from_utf16(&self, units: &[u16]) -> QjsString {
        // SAFETY: the buffer holds `units.len()` units, which QuickJS copies.
        let value =
            unsafe { qjs::JS_NewStringUTF16(self.context(), units.as_ptr(), units.len() as _) };
        QjsString(self.complete(value).expect("a string can be allocated").0)
    }
}

impl ExecutionContext<QjsTypes> for QjsEngine {
    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn to_primitive(
        &mut self,
        input: QjsValue,
        preferred_type: Option<PreferredType>,
    ) -> Completion<QjsValue, QjsTypes> {
        if !input.is_object() {
            return Ok(input);
        }
        let hint = self.string_value(match preferred_type {
            None => "default",
            Some(PreferredType::String) => "string",
            Some(PreferredType::Number) => "number",
        });
        self.call_helper(Helper::ToPrimitive, &[input.0.raw(), hint.0.raw()])
    }
    fn to_boolean(&self, value: &QjsValue) -> bool {
        // SAFETY: the value is live; ToBoolean runs no script.
        unsafe { qjs::JS_ToBool(self.context(), value.0.raw()) == 1 }
    }
    fn to_number(&mut self, value: QjsValue) -> Completion<f64, QjsTypes> {
        // SAFETY: the value is live.
        let number = self.complete(unsafe { qjs::JS_ToNumber(self.context(), value.0.raw()) })?;
        match QjsTypes::value_as_number(&number) {
            Some(number) => Ok(number),
            None => Err(self.new_type_error("cannot convert bigint to number")),
        }
    }
    fn to_numeric(&mut self, value: QjsValue) -> Completion<Numeric<QjsTypes>, QjsTypes> {
        let primitive = self.to_primitive(value, Some(PreferredType::Number))?;
        match QjsTypes::value_as_bigint(&primitive) {
            Some(bigint) => Ok(Numeric::BigInt(bigint)),
            None => self.to_number(primitive).map(Numeric::Number),
        }
    }
    fn to_int32(&mut self, value: QjsValue) -> Completion<i32, QjsTypes> {
        Ok(self.to_uint32(value)? as i32)
    }
    fn to_uint32(&mut self, value: QjsValue) -> Completion<u32, QjsTypes> {
        Ok(modulo_u32(self.to_number(value)?))
    }
    fn to_int16(&mut self, value: QjsValue) -> Completion<i16, QjsTypes> {
        Ok(self.to_uint32(value)? as i16)
    }
    fn to_uint16(&mut self, value: QjsValue) -> Completion<u16, QjsTypes> {
        Ok(self.to_uint32(value)? as u16)
    }
    fn to_int8(&mut self, value: QjsValue) -> Completion<i8, QjsTypes> {
        Ok(self.to_uint32(value)? as i8)
    }
    fn to_uint8(&mut self, value: QjsValue) -> Completion<u8, QjsTypes> {
        Ok(self.to_uint32(value)? as u8)
    }
    fn to_uint8_clamp(&mut self, value: QjsValue) -> Completion<u8, QjsTypes> {
        // The cast saturates and maps NaN to zero.
        Ok(self.to_number(value)?.round_ties_even() as u8)
    }
    fn to_bigint(&mut self, value: QjsValue) -> Completion<QjsBigInt, QjsTypes> {
        self.call_helper(Helper::ToBigInt, &[value.0.raw()])
            .map(|bigint| QjsBigInt(bigint.0))
    }
    fn string_to_bigint(&mut self, string: QjsString) -> Option<QjsBigInt> {
        let bigint = self
            .call_helper(Helper::StringToBigInt, &[string.0.raw()])
            .ok()?;
        QjsTypes::value_as_bigint(&bigint)
    }
    fn to_js_string(&mut self, value: QjsValue) -> Completion<QjsString, QjsTypes> {
        // SAFETY: the value is live.
        self.complete(unsafe { qjs::JS_ToString(self.context(), value.0.raw()) })
            .map(|string| QjsString(string.0))
    }
    fn to_object(&mut self, value: QjsValue) -> Completion<QjsObject, QjsTypes> {
        // SAFETY: the value is live.
        let object = unsafe { qjs::JS_ToObject(self.context(), value.0.raw()) };
        self.complete_object(object)
    }
    fn to_property_key(&mut self, value: QjsValue) -> Completion<QjsPropertyKey, QjsTypes> {
        // SAFETY: the value is live.
        let atom = unsafe { qjs::JS_ValueToAtom(self.context(), value.0.raw()) };
        if atom == qjs::JS_ATOM_NULL {
            Err(self.exception())
        } else {
            Ok(self.atom_key(atom))
        }
    }
    fn to_length(&mut self, value: QjsValue) -> Completion<u64, QjsTypes> {
        // The cast truncates, saturates, and maps NaN to zero.
        Ok(self.to_number(value)?.min(9_007_199_254_740_991.0) as u64)
    }
    fn canonical_numeric_index_string(&self, argument: &QjsString) -> Option<f64> {
        let text = argument.to_rust_string();
        if text == "-0" {
            return Some(-0.0);
        }
        // SAFETY: the string is live; converting it runs no script.
        let number = self
            .complete(unsafe { qjs::JS_ToNumber(self.context(), argument.0.raw()) })
            .ok()?;
        // SAFETY: as above.
        let canonical = self
            .complete(unsafe { qjs::JS_ToString(self.context(), number.0.raw()) })
            .ok()?;
        (QjsString(canonical.0) == *argument)
            .then(|| QjsTypes::value_as_number(&number))
            .flatten()
    }
    fn to_index(&mut self, value: QjsValue) -> Completion<u64, QjsTypes> {
        let number = self.to_number(value)?;
        let integer = if number.is_nan() { 0.0 } else { number.trunc() };
        if !(0.0..=9_007_199_254_740_991.0).contains(&integer) {
            return Err(self.new_range_error("Invalid index"));
        }
        Ok(integer as u64)
    }
    fn require_object_coercible(&mut self, value: QjsValue) -> Completion<QjsValue, QjsTypes> {
        if QjsTypes::value_is_undefined(&value) || QjsTypes::value_is_null(&value) {
            Err(self.new_type_error("Cannot convert undefined or null to object"))
        } else {
            Ok(value)
        }
    }
    fn is_array(&mut self, value: &QjsValue) -> Completion<bool, QjsTypes> {
        self.helper_bool(Helper::IsArray, &[value.0.raw()])
    }
    fn is_constructor(&self, value: &QjsValue) -> bool {
        // SAFETY: the value is live, and the call only reads its flags.
        unsafe { qjs::JS_IsConstructor(self.context(), value.0.raw()) }
    }
    fn is_extensible(&mut self, object: &QjsObject) -> Completion<bool, QjsTypes> {
        // SAFETY: the object is live.
        self.complete_status(unsafe { qjs::JS_IsExtensible(self.context(), object.0.raw()) })
    }
    fn is_integral_number(&self, value: &QjsValue) -> bool {
        QjsTypes::value_as_number(value)
            .is_some_and(|number| number.is_finite() && number.trunc() == number)
    }
    fn is_property_key(&self, value: &QjsValue) -> bool {
        QjsTypes::value_as_string(value).is_some() || QjsTypes::value_as_symbol(value).is_some()
    }
    fn same_value(&self, x: &QjsValue, y: &QjsValue) -> bool {
        x == y
    }
    fn object_identity_hash(&self, object: &QjsObject) -> u32 {
        // Objects are at least 16-byte aligned.
        (object.0.address() >> 4) as u32
    }
    fn same_value_zero(&self, x: &QjsValue, y: &QjsValue) -> bool {
        // SAFETY: both values are live.
        unsafe { qjs::JS_IsSameValueZero(self.context(), x.0.raw(), y.0.raw()) }
    }
    fn is_loosely_equal(&mut self, x: QjsValue, y: QjsValue) -> Completion<bool, QjsTypes> {
        // SAFETY: both values are live.
        self.complete_status(unsafe { qjs::JS_IsEqual(self.context(), x.0.raw(), y.0.raw()) })
    }
    fn is_strictly_equal(&self, x: &QjsValue, y: &QjsValue) -> bool {
        // SAFETY: both values are live.
        unsafe { qjs::JS_IsStrictEqual(self.context(), x.0.raw(), y.0.raw()) }
    }

    fn get(
        &mut self,
        object: QjsObject,
        property_key: QjsPropertyKey,
    ) -> Completion<QjsValue, QjsTypes> {
        self.get_v(QjsValue(object.0), property_key)
    }
    fn get_v(
        &mut self,
        value: QjsValue,
        property_key: QjsPropertyKey,
    ) -> Completion<QjsValue, QjsTypes> {
        // SAFETY: the value and key are live.
        self.complete(unsafe {
            qjs::JS_GetProperty(self.context(), value.0.raw(), property_key.0.raw())
        })
    }
    fn set(
        &mut self,
        object: QjsObject,
        property_key: QjsPropertyKey,
        value: QjsValue,
        throw: bool,
    ) -> Completion<(), QjsTypes> {
        if throw {
            // SAFETY: the object and key are live; the value reference is
            // moved in.
            let status = unsafe {
                qjs::JS_SetProperty(
                    self.context(),
                    object.0.raw(),
                    property_key.0.raw(),
                    value.0.to_owned_raw(),
                )
            };
            return self.complete_status(status).map(|_| ());
        }
        let key = self.value_from_property_key(property_key);
        self.call_helper(
            Helper::ReflectSet,
            &[object.0.raw(), key.0.raw(), value.0.raw()],
        )
        .map(|_| ())
    }
    fn create_data_property(
        &mut self,
        object: QjsObject,
        property_key: QjsPropertyKey,
        value: QjsValue,
    ) -> Completion<bool, QjsTypes> {
        // SAFETY: the object and key are live; the value reference is moved in.
        self.complete_status(unsafe {
            qjs::JS_DefinePropertyValue(
                self.context(),
                object.0.raw(),
                property_key.0.raw(),
                value.0.to_owned_raw(),
                qjs::JS_PROP_C_W_E as i32,
            )
        })
    }
    fn to_property_descriptor(
        &mut self,
        object: QjsObject,
    ) -> Completion<PropertyDescriptor<QjsTypes>, QjsTypes> {
        let present = |engine: &mut Self, name: &str| {
            let key = engine.property_key_from_str(name);
            engine.has_property(object.clone(), key)
        };
        let enumerable = self.property_boolean(&object, "enumerable")?;
        let configurable = self.property_boolean(&object, "configurable")?;
        let value = if present(self, "value")? {
            Some(EcmascriptHost::get(self, &object, "value")?)
        } else {
            None
        };
        let writable = self.property_boolean(&object, "writable")?;
        let has_get = present(self, "get")?;
        let get = if has_get {
            self.accessor_field(&object, "get")?
        } else {
            None
        };
        let has_set = present(self, "set")?;
        let set = if has_set {
            self.accessor_field(&object, "set")?
        } else {
            None
        };
        if (has_get || has_set) && (value.is_some() || writable.is_some()) {
            return Err(self.new_type_error(
                "Invalid property descriptor: cannot have both accessor and data fields",
            ));
        }
        Ok(PropertyDescriptor {
            value,
            writable,
            get,
            set,
            enumerable,
            configurable,
        })
    }
    fn define_property_or_throw(
        &mut self,
        object: QjsObject,
        property_key: QjsPropertyKey,
        descriptor: PropertyDescriptor<QjsTypes>,
    ) -> Completion<(), QjsTypes> {
        let mut flags = qjs::JS_PROP_THROW;
        let mut field = |value: Option<bool>, has: u32, bit: u32| match value {
            Some(true) => flags |= has | bit,
            Some(false) => flags |= has,
            None => {}
        };
        field(
            descriptor.writable,
            qjs::JS_PROP_HAS_WRITABLE,
            qjs::JS_PROP_WRITABLE,
        );
        field(
            descriptor.enumerable,
            qjs::JS_PROP_HAS_ENUMERABLE,
            qjs::JS_PROP_ENUMERABLE,
        );
        field(
            descriptor.configurable,
            qjs::JS_PROP_HAS_CONFIGURABLE,
            qjs::JS_PROP_CONFIGURABLE,
        );
        field(
            descriptor.value.is_some().then_some(false),
            qjs::JS_PROP_HAS_VALUE,
            0,
        );
        field(
            descriptor.get.is_some().then_some(false),
            qjs::JS_PROP_HAS_GET,
            0,
        );
        field(
            descriptor.set.is_some().then_some(false),
            qjs::JS_PROP_HAS_SET,
            0,
        );
        let raw = |handle: Option<&Handle>| handle.map_or(qjs::JS_UNDEFINED, Handle::raw);
        // SAFETY: every value is held by `object`, the key, or `descriptor`.
        let status = unsafe {
            qjs::JS_DefineProperty(
                self.context(),
                object.0.raw(),
                property_key.0.raw(),
                raw(descriptor.value.as_ref().map(|value| &value.0)),
                raw(descriptor.get.as_ref().map(|getter| &getter.0)),
                raw(descriptor.set.as_ref().map(|setter| &setter.0)),
                flags as i32,
            )
        };
        self.complete_status(status).map(|_| ())
    }
    fn delete_property_or_throw(
        &mut self,
        object: QjsObject,
        property_key: QjsPropertyKey,
    ) -> Completion<(), QjsTypes> {
        // SAFETY: the object and key are live.
        let status = unsafe {
            qjs::JS_DeleteProperty(
                self.context(),
                object.0.raw(),
                property_key.0.raw(),
                qjs::JS_PROP_THROW as i32,
            )
        };
        self.complete_status(status).map(|_| ())
    }
    fn get_prototype_of(&mut self, object: QjsObject) -> Completion<Option<QjsObject>, QjsTypes> {
        // SAFETY: the object is live.
        let prototype =
            self.complete(unsafe { qjs::JS_GetPrototype(self.context(), object.0.raw()) })?;
        Ok(QjsTypes::value_as_object(&prototype))
    }
    fn set_prototype(
        &mut self,
        object: QjsObject,
        prototype: Option<QjsObject>,
    ) -> Completion<bool, QjsTypes> {
        let prototype = prototype
            .as_ref()
            .map_or(qjs::JS_NULL, |object| object.0.raw());
        self.helper_bool(Helper::SetPrototypeOf, &[object.0.raw(), prototype])
    }
    fn get_method(
        &mut self,
        value: QjsValue,
        property_key: QjsPropertyKey,
    ) -> Completion<Option<QjsObject>, QjsTypes> {
        let method = self.get_v(value, property_key)?;
        if QjsTypes::value_is_undefined(&method) || QjsTypes::value_is_null(&method) {
            return Ok(None);
        }
        if !self.is_callable(&method) {
            return Err(self.new_type_error("property is not a function"));
        }
        Ok(Some(QjsObject(method.0)))
    }
    fn has_property(
        &mut self,
        object: QjsObject,
        property_key: QjsPropertyKey,
    ) -> Completion<bool, QjsTypes> {
        // SAFETY: the object and key are live.
        self.complete_status(unsafe {
            qjs::JS_HasProperty(self.context(), object.0.raw(), property_key.0.raw())
        })
    }
    fn has_own_property(
        &mut self,
        object: QjsObject,
        property_key: QjsPropertyKey,
    ) -> Completion<bool, QjsTypes> {
        // SAFETY: the object and key are live; no descriptor is requested.
        self.complete_status(unsafe {
            qjs::JS_GetOwnProperty(
                self.context(),
                std::ptr::null_mut(),
                object.0.raw(),
                property_key.0.raw(),
            )
        })
    }
    fn own_property_keys(
        &mut self,
        object: QjsObject,
    ) -> Completion<Vec<QjsPropertyKey>, QjsTypes> {
        let mut table = std::ptr::null_mut();
        let mut length = 0;
        // SAFETY: the object is live. On success the table holds `length`
        // owned atoms; each is duplicated before the table is released.
        unsafe {
            let status = qjs::JS_GetOwnPropertyNames(
                self.context(),
                &mut table,
                &mut length,
                object.0.raw(),
                (qjs::JS_GPN_STRING_MASK | qjs::JS_GPN_SYMBOL_MASK) as i32,
            );
            self.complete_status(status)?;
            let keys = (0..length as usize)
                .map(|index| {
                    self.atom_key(qjs::JS_DupAtom(self.context(), (*table.add(index)).atom))
                })
                .collect();
            qjs::JS_FreePropertyEnum(self.context(), table, length);
            Ok(keys)
        }
    }
    fn get_own_property(
        &mut self,
        object: QjsObject,
        property_key: QjsPropertyKey,
    ) -> Completion<Option<PropertyDescriptor<QjsTypes>>, QjsTypes> {
        let mut descriptor = qjs::JSPropertyDescriptor {
            flags: 0,
            value: qjs::JS_UNDEFINED,
            getter: qjs::JS_UNDEFINED,
            setter: qjs::JS_UNDEFINED,
        };
        // SAFETY: the object and key are live.
        let status = unsafe {
            qjs::JS_GetOwnProperty(
                self.context(),
                &mut descriptor,
                object.0.raw(),
                property_key.0.raw(),
            )
        };
        if !self.complete_status(status)? {
            return Ok(None);
        }
        // A present property fills the descriptor with owned values.
        let value = self.adopt(descriptor.value);
        let getter = self.adopt(descriptor.getter);
        let setter = self.adopt(descriptor.setter);
        let flag = |bit: u32| descriptor.flags as u32 & bit != 0;
        let accessor = flag(qjs::JS_PROP_GETSET);
        Ok(Some(PropertyDescriptor {
            value: (!accessor).then_some(value),
            writable: (!accessor).then(|| flag(qjs::JS_PROP_WRITABLE)),
            get: QjsTypes::value_as_object(&getter),
            set: QjsTypes::value_as_object(&setter),
            enumerable: Some(flag(qjs::JS_PROP_ENUMERABLE)),
            configurable: Some(flag(qjs::JS_PROP_CONFIGURABLE)),
        }))
    }
    fn construct(
        &mut self,
        function: QjsObject,
        args: &[QjsValue],
        new_target: Option<QjsObject>,
    ) -> Completion<QjsObject, QjsTypes> {
        let args: Vec<_> = args.iter().map(|arg| arg.0.raw()).collect();
        let new_target = new_target.as_ref().unwrap_or(&function);
        // SAFETY: every value is held by the caller, and QuickJS does not
        // write through `argv`.
        let object = unsafe {
            qjs::JS_CallConstructor2(
                self.context(),
                function.0.raw(),
                new_target.0.raw(),
                args.len() as i32,
                args.as_ptr().cast_mut(),
            )
        };
        self.complete_object(object)
    }
    fn set_integrity_level(
        &mut self,
        object: QjsObject,
        level: IntegrityLevel,
    ) -> Completion<bool, QjsTypes> {
        let frozen = self.value_from_bool(level.is_frozen());
        self.helper_bool(Helper::SetIntegrity, &[object.0.raw(), frozen.0.raw()])
    }
    fn test_integrity_level(
        &mut self,
        object: QjsObject,
        level: IntegrityLevel,
    ) -> Completion<bool, QjsTypes> {
        let frozen = self.value_from_bool(level.is_frozen());
        self.helper_bool(Helper::TestIntegrity, &[object.0.raw(), frozen.0.raw()])
    }
    fn species_constructor(
        &mut self,
        object: QjsObject,
        default_constructor: QjsObject,
    ) -> Completion<QjsObject, QjsTypes> {
        let constructor = self.call_helper(
            Helper::SpeciesConstructor,
            &[object.0.raw(), default_constructor.0.raw()],
        )?;
        if self.is_constructor(&constructor) {
            Ok(QjsObject(constructor.0))
        } else {
            Err(self.new_type_error("species is not a constructor"))
        }
    }
    fn get_function_realm(&mut self, function: &QjsObject) -> Completion<QjsRealm, QjsTypes> {
        let class = self.shared().function_class;
        // SAFETY: `function` is live for the borrow.
        let native = unsafe { gc::native_function_of(function.0.raw(), class) };
        // Note: the C API does not expose the realm of a script function.
        Ok(native.map_or_else(|| self.realm.clone(), |native| native.realm.clone()))
    }

    fn get_iterator(
        &mut self,
        object: QjsValue,
        kind: IteratorKind,
        method: Option<QjsObject>,
    ) -> Completion<IteratorRecord<QjsTypes>, QjsTypes> {
        if kind.is_async() {
            let method = match method {
                Some(method) => Some(method),
                None => {
                    let key = self.property_key_from_well_known_symbol("asyncIterator");
                    self.get_method(object.clone(), key)?
                }
            };
            if let Some(method) = method {
                return self.iterator_from_method(&object, &method);
            }
            let sync = self.get_iterator(object, IteratorKind::Sync, None)?;
            let iterator = self.helper_object(
                Helper::AsyncFromSync,
                &[sync.iterator.0.raw(), sync.next_method.0.raw()],
            )?;
            let next = EcmascriptHost::get(self, &iterator, "next")?;
            return Ok(IteratorRecord {
                iterator,
                next_method: self.expect_object(next)?,
                done: false,
            });
        }
        let method = match method {
            Some(method) => Some(method),
            None => {
                let key = self.property_key_from_well_known_symbol("iterator");
                self.get_method(object.clone(), key)?
            }
        };
        match method {
            Some(method) => self.iterator_from_method(&object, &method),
            None => Err(self.new_type_error("object is not iterable")),
        }
    }
    fn iterator_step_value(
        &mut self,
        iterator: &mut IteratorRecord<QjsTypes>,
    ) -> Completion<Option<QjsValue>, QjsTypes> {
        let receiver = QjsValue(iterator.iterator.0.clone());
        // The record is done after any abrupt completion.
        iterator.done = true;
        let result = EcmascriptHost::call(self, &iterator.next_method, &receiver, &[])?;
        let result = self.expect_object(result)?;
        let done = EcmascriptHost::get(self, &result, "done")?;
        if self.to_boolean(&done) {
            return Ok(None);
        }
        let value = EcmascriptHost::get(self, &result, "value")?;
        iterator.done = false;
        Ok(Some(value))
    }
    fn iterator_close(
        &mut self,
        iterator: IteratorRecord<QjsTypes>,
        completion: Completion<QjsValue, QjsTypes>,
    ) -> Completion<QjsValue, QjsTypes> {
        let receiver = QjsValue(iterator.iterator.0);
        let key = self.property_key_from_str("return");
        let inner = match self.get_method(receiver.clone(), key) {
            Ok(Some(method)) => EcmascriptHost::call(self, &method, &receiver, &[]),
            Ok(None) => return completion,
            Err(error) => Err(error),
        };
        let value = completion?;
        let inner = inner?;
        self.expect_object(inner)?;
        Ok(value)
    }
    fn async_iterator_close(
        &mut self,
        iterator: IteratorRecord<QjsTypes>,
        completion: Completion<QjsValue, QjsTypes>,
    ) -> Completion<QjsValue, QjsTypes> {
        self.iterator_close(iterator, completion)
    }

    fn current_realm(&self) -> QjsRealm {
        self.realm.clone()
    }
    fn realm_global_object(&self) -> QjsObject {
        self.global_object()
    }
    fn realm_intrinsics(&self, realm: &QjsRealm) -> RealmIntrinsics<QjsTypes> {
        let engine = QjsEngine::lent(realm.clone());
        let table = engine
            .call_helper(Helper::Intrinsics, &[])
            .expect("the intrinsics helper does not throw");
        let mut intrinsics = engine.elements(&QjsObject(table.0)).into_iter();
        let mut next = || {
            QjsObject(
                intrinsics
                    .next()
                    .expect("prelude.js lists every intrinsic")
                    .0,
            )
        };
        // Fields are in the order of `intrinsics` in `prelude.js`.
        RealmIntrinsics {
            array_buffer: next(),
            shared_array_buffer: next(),
            promise: next(),
            object: next(),
            function: next(),
            error: next(),
            type_error: next(),
            range_error: next(),
            syntax_error: next(),
            reference_error: next(),
            uri_error: next(),
            eval_error: next(),
            array: next(),
            uint8_array: next(),
            boolean: next(),
            number: next(),
            string: next(),
            bigint: next(),
            date: next(),
            regexp: next(),
            map: next(),
            set: next(),
            boolean_prototype: next(),
            number_prototype: next(),
            string_prototype: next(),
            bigint_prototype: next(),
            date_prototype: next(),
            regexp_prototype: next(),
            map_prototype: next(),
            set_prototype: next(),
            error_prototype: next(),
            type_error_prototype: next(),
            range_error_prototype: next(),
            syntax_error_prototype: next(),
            reference_error_prototype: next(),
            uri_error_prototype: next(),
            eval_error_prototype: next(),
            object_prototype: next(),
            function_prototype: next(),
            async_iterator_prototype: next(),
            iterator_prototype: next(),
        }
    }

    fn enqueue_job(&mut self, job: Box<dyn FnOnce()>) {
        let realm = self.realm.clone();
        self.enqueue_job_with_realm(realm, Box::new(move |_| job()));
    }
    fn enqueue_job_with_realm(&mut self, realm: QjsRealm, job: RealmJob<QjsTypes>) {
        let holder = gc::create_platform(
            self,
            qjs::JS_NULL,
            Box::new(QueuedJob(RefCell::new(Some((realm, job))))),
        );
        // SAFETY: the queue duplicates the argument. The base context outlives
        // every queued job.
        let status = unsafe {
            qjs::JS_EnqueueJob(
                self.shared().base_context(),
                Some(run_queued_job),
                1,
                &mut holder.0.raw(),
            )
        };
        assert_eq!(status, 0, "QuickJS job allocation failed");
    }
    fn run_jobs(&mut self) {
        self.run_pending_jobs();
    }

    fn is_detached_buffer(&self, buffer: &QjsObject) -> bool {
        self.buffer_bytes(buffer).is_none()
    }
    fn is_fixed_length_array_buffer(&self, buffer: &QjsObject) -> bool {
        // Note: the getter throws for a SharedArrayBuffer, which this backend
        // only creates with a fixed length.
        !self
            .helper_bool(Helper::IsResizable, &[buffer.0.raw()])
            .unwrap_or(false)
    }
    fn array_buffer_byte_length(&self, buffer: &QjsObject) -> u64 {
        self.buffer_bytes(buffer)
            .map_or(0, |bytes| bytes.len() as u64)
    }
    fn allocate_array_buffer(
        &mut self,
        constructor: QjsObject,
        byte_length: u64,
        max_byte_length: Option<u64>,
    ) -> Completion<QjsObject, QjsTypes> {
        let mut args = vec![self.number(byte_length as f64)];
        if let Some(max_byte_length) = max_byte_length {
            let options = self.create_plain_object(None);
            let maximum = self.number(max_byte_length as f64);
            self.object_set_property(options.clone(), "maxByteLength", maximum)?;
            args.push(QjsValue(options.0));
        }
        self.construct(constructor, &args, None)
    }
    fn clone_array_buffer(
        &mut self,
        source: QjsObject,
        source_byte_offset: u64,
        source_length: u64,
        _clone_constructor: QjsObject,
    ) -> Completion<QjsObject, QjsTypes> {
        let Some(bytes) = self.buffer_bytes(&source) else {
            return Err(self.new_type_error("Cannot clone a detached ArrayBuffer"));
        };
        let range = usize::try_from(source_byte_offset)
            .ok()
            .zip(usize::try_from(source_length).ok())
            .and_then(|(offset, length)| bytes.get(offset..offset.checked_add(length)?));
        let Some(bytes) = range else {
            return Err(self.new_range_error("source range is outside the bounds of the buffer"));
        };
        // SAFETY: QuickJS copies `bytes.len()` bytes before anything can move
        // the source buffer.
        let clone =
            unsafe { qjs::JS_NewArrayBufferCopy(self.context(), bytes.as_ptr(), bytes.len() as _) };
        self.complete_object(clone)
    }
    fn detach_array_buffer(
        &mut self,
        buffer: QjsObject,
        _key: Option<QjsValue>,
    ) -> Completion<(), QjsTypes> {
        // SAFETY: the buffer is live.
        unsafe { qjs::JS_DetachArrayBuffer(self.context(), buffer.0.raw()) };
        Ok(())
    }
    fn get_value_from_buffer(
        &mut self,
        buffer: &QjsObject,
        byte_index: u64,
        element_type: TypedArrayElementType,
        _is_typed_array: bool,
        _order: SharedMemoryOrder,
    ) -> QjsValue {
        let (_, size) = element_kind(element_type);
        let index = byte_index as usize;
        let Some(bytes) = self
            .buffer_bytes(buffer)
            .and_then(|bytes| bytes.get(index..index.checked_add(size)?))
            .map(<[u8]>::to_vec)
        else {
            return self.value_undefined();
        };
        macro_rules! read {
            ($ty:ty) => {
                <$ty>::from_ne_bytes(bytes.try_into().expect("the slice has the element size"))
            };
        }
        match element_type {
            TypedArrayElementType::Int8 => self.number(f64::from(read!(i8))),
            TypedArrayElementType::Uint8 | TypedArrayElementType::Uint8Clamped => {
                self.number(f64::from(read!(u8)))
            }
            TypedArrayElementType::Int16 => self.number(f64::from(read!(i16))),
            TypedArrayElementType::Uint16 => self.number(f64::from(read!(u16))),
            TypedArrayElementType::Int32 => self.number(f64::from(read!(i32))),
            TypedArrayElementType::Uint32 => self.number(f64::from(read!(u32))),
            TypedArrayElementType::Float32 => self.number(f64::from(read!(f32))),
            TypedArrayElementType::Float64 => self.number(read!(f64)),
            TypedArrayElementType::BigInt64 => self.value_from_bigint(read!(i64)),
            TypedArrayElementType::BigUint64 | TypedArrayElementType::Float16 => self
                .typed_element(buffer, byte_index, element_type)
                .unwrap_or_else(|error| error),
        }
    }
    fn set_value_in_buffer(
        &mut self,
        buffer: &QjsObject,
        byte_index: u64,
        element_type: TypedArrayElementType,
        value: QjsValue,
        _is_typed_array: bool,
        _order: SharedMemoryOrder,
    ) -> Completion<(), QjsTypes> {
        let (_, size) = element_kind(element_type);
        // A one-element array of the type performs the numeric conversion.
        let constructor = self.realm_intrinsics(&self.realm).array_buffer;
        let scratch =
            ExecutionContext::allocate_array_buffer(self, constructor, size as u64, None)?;
        let view =
            self.construct_typed_array_view(element_type, scratch.clone(), 0, size as u64)?;
        let key = self.property_key_from_index(0);
        self.set(view, key, value, true)?;
        let bytes = self
            .buffer_bytes(&scratch)
            .expect("the scratch buffer is attached")
            .to_vec();
        self.write_buffer(buffer, byte_index, &bytes)
    }
    fn set_buffer_bytes(
        &mut self,
        buffer: &QjsObject,
        byte_offset: u64,
        bytes: &[u8],
    ) -> Completion<(), QjsTypes> {
        self.write_buffer(buffer, byte_offset, bytes)
    }
    fn typed_array_buffer(&mut self, array: &QjsObject) -> Completion<QjsObject, QjsTypes> {
        self.helper_object(Helper::TypedArrayBuffer, &[array.0.raw()])
    }
    fn typed_array_byte_offset(&mut self, array: &QjsObject) -> Completion<u64, QjsTypes> {
        self.helper_number(Helper::TypedArrayOffset, &[array.0.raw()])
            .map(|offset| offset as u64)
    }
    fn typed_array_byte_length(&mut self, array: &QjsObject) -> Completion<u64, QjsTypes> {
        self.helper_number(Helper::TypedArrayLength, &[array.0.raw()])
            .map(|length| length as u64)
    }
    fn typed_array_element_type(&self, array: &QjsObject) -> Option<TypedArrayElementType> {
        // SAFETY: the object is live, and the call only reads its class.
        Some(match unsafe { qjs::JS_GetTypedArrayType(array.0.raw()) } {
            0 => TypedArrayElementType::Uint8Clamped,
            1 => TypedArrayElementType::Int8,
            2 => TypedArrayElementType::Uint8,
            3 => TypedArrayElementType::Int16,
            4 => TypedArrayElementType::Uint16,
            5 => TypedArrayElementType::Int32,
            6 => TypedArrayElementType::Uint32,
            7 => TypedArrayElementType::BigInt64,
            8 => TypedArrayElementType::BigUint64,
            9 => TypedArrayElementType::Float16,
            10 => TypedArrayElementType::Float32,
            11 => TypedArrayElementType::Float64,
            _ => return None,
        })
    }
    fn typed_array_copy_bytes(&mut self, array: &QjsObject) -> Completion<Vec<u8>, QjsTypes> {
        let buffer = self.typed_array_buffer(array)?;
        let offset = self.helper_number(Helper::TypedArrayOffset, &[array.0.raw()])?;
        let length = self.helper_number(Helper::TypedArrayLength, &[array.0.raw()])?;
        Ok(self.view_bytes(&buffer, offset, length))
    }
    fn construct_typed_array_view(
        &mut self,
        element_type: TypedArrayElementType,
        buffer: QjsObject,
        byte_offset: u64,
        byte_length: u64,
    ) -> Completion<QjsObject, QjsTypes> {
        let (kind, size) = element_kind(element_type);
        self.helper_object(
            Helper::NewTypedArray,
            &[
                qjs::JS_MKVAL(qjs::JS_TAG_INT, kind),
                buffer.0.raw(),
                qjs::JS_NewFloat64(byte_offset as f64),
                qjs::JS_NewFloat64((byte_length / size as u64) as f64),
            ],
        )
    }
    fn data_view_buffer(&mut self, view: &QjsObject) -> Completion<QjsObject, QjsTypes> {
        self.helper_object(Helper::DataViewBuffer, &[view.0.raw()])
    }
    fn data_view_byte_offset(&mut self, view: &QjsObject) -> Completion<u64, QjsTypes> {
        self.helper_number(Helper::DataViewOffset, &[view.0.raw()])
            .map(|offset| offset as u64)
    }
    fn data_view_byte_length(&mut self, view: &QjsObject) -> Completion<u64, QjsTypes> {
        self.helper_number(Helper::DataViewLength, &[view.0.raw()])
            .map(|length| length as u64)
    }
    fn data_view_copy_bytes(&mut self, view: &QjsObject) -> Completion<Vec<u8>, QjsTypes> {
        let buffer = self.data_view_buffer(view)?;
        if self.is_detached_buffer(&buffer) {
            return Ok(Vec::new());
        }
        let offset = self.helper_number(Helper::DataViewOffset, &[view.0.raw()])?;
        let length = self.helper_number(Helper::DataViewLength, &[view.0.raw()])?;
        Ok(self.view_bytes(&buffer, offset, length))
    }
    fn construct_data_view_from_buffer(
        &mut self,
        buffer: QjsObject,
        byte_offset: u64,
        byte_length: u64,
    ) -> Completion<QjsObject, QjsTypes> {
        self.helper_object(
            Helper::NewDataView,
            &[
                buffer.0.raw(),
                qjs::JS_NewFloat64(byte_offset as f64),
                qjs::JS_NewFloat64(byte_length as f64),
            ],
        )
    }
    fn array_buffer_data(&self, buffer: &QjsObject) -> Option<Vec<u8>> {
        self.buffer_bytes(buffer).map(<[u8]>::to_vec)
    }

    fn get_date_value(&mut self, date: &QjsObject) -> Completion<f64, QjsTypes> {
        self.helper_number(Helper::DateValue, &[date.0.raw()])
    }
    fn get_regexp_source(&mut self, regexp: &QjsObject) -> Completion<String, QjsTypes> {
        let source = self.call_helper(Helper::RegExpSource, &[regexp.0.raw()])?;
        self.to_rust_string(source)
    }
    fn get_regexp_flags(&mut self, regexp: &QjsObject) -> Completion<String, QjsTypes> {
        let flags = self.call_helper(Helper::RegExpFlags, &[regexp.0.raw()])?;
        self.to_rust_string(flags)
    }
    fn regexp_create(
        &mut self,
        pattern: QjsValue,
        flags: QjsValue,
    ) -> Completion<QjsObject, QjsTypes> {
        self.helper_object(Helper::RegExpCreate, &[pattern.0.raw(), flags.0.raw()])
    }
    fn regexp_builtin_exec(
        &mut self,
        regexp: &QjsObject,
        input: QjsString,
    ) -> Completion<Option<Vec<Option<String>>>, QjsTypes> {
        let result = self.call_helper(Helper::RegExpExec, &[regexp.0.raw(), input.0.raw()])?;
        let Some(captures) = QjsTypes::value_as_object(&result) else {
            return Ok(None);
        };
        Ok(Some(
            self.elements(&captures)
                .iter()
                .map(|capture| QjsTypes::value_as_string(capture).map(|text| text.to_rust_string()))
                .collect(),
        ))
    }
    fn map_get_entries(&mut self, map: &QjsObject) -> Completion<MapEntries<QjsTypes>, QjsTypes> {
        let entries = self.helper_object(Helper::MapEntries, &[map.0.raw()])?;
        let mut elements = self.elements(&entries).into_iter();
        Ok(std::iter::from_fn(|| elements.next().zip(elements.next())).collect())
    }
    fn map_set_entry(
        &mut self,
        map: &QjsObject,
        key: QjsValue,
        value: QjsValue,
    ) -> Completion<(), QjsTypes> {
        self.call_helper(Helper::MapSet, &[map.0.raw(), key.0.raw(), value.0.raw()])
            .map(|_| ())
    }
    fn set_get_values(&mut self, set: &QjsObject) -> Completion<Vec<QjsValue>, QjsTypes> {
        let values = self.helper_object(Helper::SetValues, &[set.0.raw()])?;
        Ok(self.elements(&values))
    }
    fn set_add_entry(&mut self, set: &QjsObject, value: QjsValue) -> Completion<(), QjsTypes> {
        self.call_helper(Helper::SetAdd, &[set.0.raw(), value.0.raw()])
            .map(|_| ())
    }

    fn promise_resolve(
        &mut self,
        constructor: QjsObject,
        x: QjsValue,
    ) -> Completion<QjsObject, QjsTypes> {
        self.helper_object(Helper::PromiseResolve, &[constructor.0.raw(), x.0.raw()])
    }
    fn new_promise_capability(
        &mut self,
        constructor: QjsObject,
    ) -> Completion<PromiseCapability<QjsTypes>, QjsTypes> {
        let parts = self.helper_object(Helper::PromiseCapability, &[constructor.0.raw()])?;
        Ok(PromiseCapability {
            promise: self.element(&parts, 0),
            resolve: QjsObject(self.element(&parts, 1).0),
            reject: QjsObject(self.element(&parts, 2).0),
        })
    }
    fn new_promise_pending(
        &mut self,
    ) -> Completion<(QjsValue, PromiseResolvers<QjsTypes>), QjsTypes> {
        let mut functions = [qjs::JS_UNDEFINED; 2];
        // SAFETY: `functions` has room for the two functions written.
        let promise = self.complete(unsafe {
            qjs::JS_NewPromiseCapability(self.context(), functions.as_mut_ptr())
        })?;
        let [resolve, reject] = functions.map(|function| QjsObject(self.adopt(function).0));
        Ok((promise, PromiseResolvers::new(resolve, reject)))
    }
    fn perform_promise_then(
        &mut self,
        promise: QjsObject,
        on_fulfilled: Option<QjsObject>,
        on_rejected: Option<QjsObject>,
        result_capability: Option<PromiseCapability<QjsTypes>>,
    ) -> Completion<QjsValue, QjsTypes> {
        let then = |engine: &Self, promise: &Handle, fulfilled, rejected| {
            let raw = |handler: Option<&QjsObject>| {
                handler.map_or(qjs::JS_UNDEFINED, |handler| handler.0.raw())
            };
            // SAFETY: the promise and handlers are live.
            engine.complete(unsafe {
                qjs::JS_PromiseThen(
                    engine.context(),
                    promise.raw(),
                    raw(fulfilled),
                    raw(rejected),
                )
            })
        };
        let derived = then(
            self,
            &promise.0,
            on_fulfilled.as_ref(),
            on_rejected.as_ref(),
        )?;
        let Some(capability) = result_capability else {
            return Ok(derived);
        };
        // Note: the C API settles an intrinsic promise, so the capability is
        // settled one job later than PerformPromiseThen settles it.
        then(
            self,
            &derived.0,
            Some(&capability.resolve),
            Some(&capability.reject),
        )?;
        Ok(capability.promise)
    }
    fn promise_state(
        &mut self,
        promise: &QjsObject,
    ) -> Completion<PromiseState<QjsTypes>, QjsTypes> {
        // SAFETY: the promise is live; the result is owned.
        let (state, result) = unsafe {
            (
                qjs::JS_PromiseState(self.context(), promise.0.raw()),
                self.adopt(qjs::JS_PromiseResult(self.context(), promise.0.raw())),
            )
        };
        match state {
            qjs::JSPromiseStateEnum_JS_PROMISE_PENDING => Ok(PromiseState::Pending),
            qjs::JSPromiseStateEnum_JS_PROMISE_FULFILLED => Ok(PromiseState::Fulfilled(result)),
            qjs::JSPromiseStateEnum_JS_PROMISE_REJECTED => Ok(PromiseState::Rejected(result)),
            _ => Err(self.new_type_error("object is not a Promise")),
        }
    }
    fn generator_start(
        &mut self,
        _generator: QjsObject,
        _closure: QjsObject,
    ) -> Completion<(), QjsTypes> {
        todo!("QuickJS generator_start")
    }

    fn global_object(&self) -> QjsObject {
        // SAFETY: the context is live; the global object is returned owned.
        QjsObject(
            self.adopt(unsafe { qjs::JS_GetGlobalObject(self.context()) })
                .0,
        )
    }
    fn property_key_from_str(&self, text: &str) -> QjsPropertyKey {
        // SAFETY: the buffer holds `text.len()` bytes, which QuickJS copies.
        self.atom_key(unsafe {
            qjs::JS_NewAtomLen(self.context(), text.as_ptr().cast(), text.len() as _)
        })
    }
    fn property_key_from_index(&self, index: u32) -> QjsPropertyKey {
        // SAFETY: the context is live.
        self.atom_key(unsafe { qjs::JS_NewAtomUInt32(self.context(), index) })
    }
    fn property_key_from_symbol(&self, symbol: &QjsSymbol) -> QjsPropertyKey {
        // SAFETY: the symbol is live; converting it runs no script.
        self.atom_key(unsafe { qjs::JS_ValueToAtom(self.context(), symbol.0.raw()) })
    }
    fn value_from_property_key(&mut self, key: QjsPropertyKey) -> QjsValue {
        // SAFETY: the key is live; the value is returned owned.
        self.adopt(unsafe { qjs::JS_AtomToValue(self.context(), key.0.raw()) })
    }
    fn property_key_from_well_known_symbol(&mut self, name: &str) -> QjsPropertyKey {
        let text = self.string_value(name);
        let symbol = self
            .call_helper(Helper::WellKnownSymbol, &[text.0.raw()])
            .expect("the symbol lookup does not throw");
        match QjsTypes::value_as_symbol(&symbol) {
            Some(symbol) => self.property_key_from_symbol(&symbol),
            None => self.property_key_from_str(name),
        }
    }
    fn property_key_to_rust_string(&self, key: &QjsPropertyKey) -> String {
        // SAFETY: the key is live; the string is returned owned. Converting a
        // symbol atom gives its description.
        let text = self.adopt(unsafe { qjs::JS_AtomToString(self.context(), key.0.raw()) });
        let text = QjsString(text.0).to_rust_string();
        if self.property_key_is_symbol(key) {
            format!("Symbol({text})")
        } else {
            text
        }
    }
    fn property_key_is_symbol(&self, key: &QjsPropertyKey) -> bool {
        // SAFETY: the key is live; the value is returned owned.
        let value = self.adopt(unsafe { qjs::JS_AtomToValue(self.context(), key.0.raw()) });
        QjsTypes::value_as_symbol(&value).is_some()
    }
    fn property_key_to_utf16(&self, key: &QjsPropertyKey) -> Vec<u16> {
        // SAFETY: the key is live; the value is returned owned.
        let value = self.adopt(unsafe { qjs::JS_AtomToValue(self.context(), key.0.raw()) });
        if QjsTypes::value_as_symbol(&value).is_some() {
            return Vec::new();
        }
        QjsString(value.0).to_utf16()
    }
    fn property_key_from_utf16(&self, units: &[u16]) -> QjsPropertyKey {
        let string = self.js_string_from_utf16(units);
        // SAFETY: the string is live; converting it runs no script.
        self.atom_key(unsafe { qjs::JS_ValueToAtom(self.context(), string.0.raw()) })
    }

    fn store_host_any(&mut self, id: TypeId, value: Box<dyn Any>) {
        // SAFETY: references into the map borrow an engine of this realm, and
        // the engines that exist at once are nested calls, so `&mut self`
        // excludes them.
        let replaced = unsafe { (*self.realm.state.host_any.get()).insert(id, value) };
        drop(replaced);
    }
    fn get_host_any(&self, id: &TypeId) -> Option<&dyn Any> {
        // SAFETY: as in `store_host_any`; the map is changed only through
        // `&mut self`.
        unsafe { (*self.realm.state.host_any.get()).get(id) }.map(|value| &**value)
    }
    fn remove_host_any(&mut self, id: &TypeId) -> Option<Box<dyn Any>> {
        // SAFETY: as in `store_host_any`.
        unsafe { (*self.realm.state.host_any.get()).remove(id) }
    }

    fn create_object_with_any(
        &mut self,
        prototype: QjsObject,
        data: Box<dyn Any + 'static>,
    ) -> QjsObject {
        gc::create_platform(self, prototype.0.raw(), data)
    }
    fn with_object_any<'a>(&'a self, object: &'a QjsObject) -> Option<PlatformData<'a>> {
        gc::borrow_platform(object)
    }
    fn with_object_any_mut<'a>(&'a mut self, object: &'a QjsObject) -> Option<PlatformDataMut<'a>> {
        gc::borrow_platform_mut(object)
    }

    fn new_type_error(&mut self, message: &str) -> QjsValue {
        self.new_error(1, message)
    }
    fn new_range_error(&mut self, message: &str) -> QjsValue {
        self.new_error(2, message)
    }
    fn new_syntax_error(&mut self, message: &str) -> QjsValue {
        self.new_error(3, message)
    }
    fn create_proxy(
        &mut self,
        target: QjsObject,
        handler: QjsObject,
    ) -> Completion<QjsObject, QjsTypes> {
        self.helper_object(Helper::CreateProxy, &[target.0.raw(), handler.0.raw()])
    }
    fn js_string_to_rust_string(&self, string: &QjsString) -> String {
        string.to_rust_string()
    }
    fn js_string_to_utf16(&self, string: &QjsString) -> Vec<u16> {
        string.to_utf16()
    }
    fn value_is_proxy(&self, value: &QjsValue) -> bool {
        // SAFETY: the value is live, and the call only reads its class.
        unsafe { qjs::JS_IsProxy(value.0.raw()) }
    }
    fn create_empty_array(&mut self) -> QjsObject {
        // SAFETY: the context is live; the array is returned owned.
        let array = unsafe { qjs::JS_NewArray(self.context()) };
        self.complete_object(array)
            .expect("an array can be allocated")
    }
    fn array_push(&mut self, array: &QjsObject, value: QjsValue) -> Completion<(), QjsTypes> {
        let length = EcmascriptHost::get(self, array, "length")?;
        let length = self.to_length(length)?;
        // SAFETY: the array is live; the value reference is moved in.
        let status = unsafe {
            qjs::JS_SetPropertyInt64(
                self.context(),
                array.0.raw(),
                length as i64,
                value.0.to_owned_raw(),
            )
        };
        self.complete_status(status)?;
        let length = self.number((length + 1) as f64);
        self.object_set_property(array.clone(), "length", length)
    }
    fn create_plain_object(&mut self, prototype: Option<&QjsObject>) -> QjsObject {
        // SAFETY: the context and prototype are live; the object is returned
        // owned.
        let object = unsafe {
            match prototype {
                Some(prototype) => qjs::JS_NewObjectProto(self.context(), prototype.0.raw()),
                None => qjs::JS_NewObject(self.context()),
            }
        };
        self.complete_object(object)
            .expect("an object can be allocated")
    }
    fn json_stringify(&mut self, value: QjsValue) -> Completion<String, QjsTypes> {
        // SAFETY: the value is live.
        let text = self.complete(unsafe {
            qjs::JS_JSONStringify(
                self.context(),
                value.0.raw(),
                qjs::JS_UNDEFINED,
                qjs::JS_UNDEFINED,
            )
        })?;
        if QjsTypes::value_is_undefined(&text) {
            return Ok(String::from("null"));
        }
        self.to_rust_string(text)
    }
    fn evaluate_script(&mut self, source: &str) -> Completion<QjsValue, QjsTypes> {
        self.evaluate(source, qjs::JS_EVAL_TYPE_GLOBAL)
    }
    fn value_from_bigint(&mut self, value: i64) -> QjsValue {
        // SAFETY: the context is live; the value is returned owned.
        self.adopt(unsafe { qjs::JS_NewBigInt64(self.context(), value) })
    }
    fn create_builtin_fn_static(
        &mut self,
        behaviour: BuiltinFunction<QjsTypes>,
        length: u32,
        name: QjsPropertyKey,
        is_constructor: bool,
    ) -> QjsObject {
        self.create_native_function(
            Box::new(StaticFunction(behaviour)),
            length,
            &name,
            is_constructor,
        )
    }
}

impl QjsEngine {
    fn evaluate(&mut self, source: &str, flags: u32) -> Completion<QjsValue, QjsTypes> {
        // QuickJS reads a NUL after the source.
        let mut bytes = Vec::with_capacity(source.len() + 1);
        bytes.extend_from_slice(source.as_bytes());
        bytes.push(0);
        let mut options = qjs::JSEvalOptions {
            version: qjs::JS_EVAL_OPTIONS_VERSION as i32,
            eval_flags: flags as i32,
            filename: c"script".as_ptr(),
            line_num: 1,
        };
        // SAFETY: the context is live, and the source is NUL-terminated at
        // `source.len()`.
        self.complete(unsafe {
            qjs::JS_Eval2(
                self.context(),
                bytes.as_ptr().cast(),
                source.len() as _,
                &mut options,
            )
        })
    }

    fn typed_element(
        &mut self,
        buffer: &QjsObject,
        byte_index: u64,
        element_type: TypedArrayElementType,
    ) -> Completion<QjsValue, QjsTypes> {
        let (_, size) = element_kind(element_type);
        let constructor = self.realm_intrinsics(&self.realm).array_buffer;
        let element = ExecutionContext::clone_array_buffer(
            self,
            buffer.clone(),
            byte_index,
            size as u64,
            constructor,
        )?;
        let view = self.construct_typed_array_view(element_type, element, 0, size as u64)?;
        let key = self.property_key_from_index(0);
        ExecutionContext::get(self, view, key)
    }
}

impl JsEngine<QjsTypes> for QjsEngine {
    fn create_realm(&mut self) -> QjsRealm {
        QjsRealm::new(self.shared())
    }
    fn set_realm_global_object(
        &mut self,
        _realm: &QjsRealm,
        _global: QjsObject,
        _this_value: Option<QjsObject>,
    ) {
        // Note: a QuickJS context creates its own global object.
    }
    fn set_default_global_bindings(&mut self, _realm: &QjsRealm) -> Completion<(), QjsTypes> {
        // Note: a new QuickJS context already has the default bindings.
        Ok(())
    }
    fn evaluate_script(
        &mut self,
        source: &str,
        realm: &QjsRealm,
    ) -> Completion<QjsValue, QjsTypes> {
        QjsEngine::lent(realm.clone()).evaluate(source, qjs::JS_EVAL_TYPE_GLOBAL)
    }
    fn evaluate_module(
        &mut self,
        source: &str,
        realm: &QjsRealm,
    ) -> Completion<QjsObject, QjsTypes> {
        let mut engine = QjsEngine::lent(realm.clone());
        let module = engine.evaluate(
            source,
            qjs::JS_EVAL_TYPE_MODULE | qjs::JS_EVAL_FLAG_COMPILE_ONLY,
        )?;
        // SAFETY: a compiled module value points at its definition, which the
        // context owns. Evaluation consumes one reference to the module.
        let (definition, evaluation) = unsafe {
            (
                qjs::JS_VALUE_GET_PTR(module.0.raw()).cast(),
                qjs::JS_EvalFunction(engine.context(), module.0.to_owned_raw()),
            )
        };
        let evaluation = engine.complete(evaluation)?;
        if let Some(promise) = QjsTypes::value_as_object(&evaluation)
            && let PromiseState::Rejected(error) = engine.promise_state(&promise)?
        {
            return Err(error);
        }
        // SAFETY: the context keeps the evaluated module's definition.
        let namespace = unsafe { qjs::JS_GetModuleNamespace(engine.context(), definition) };
        engine.complete_object(namespace)
    }
    fn allocate_array_buffer(
        &mut self,
        constructor: QjsObject,
        byte_length: u64,
        max_byte_length: Option<u64>,
    ) -> Completion<QjsObject, QjsTypes> {
        ExecutionContext::allocate_array_buffer(self, constructor, byte_length, max_byte_length)
    }
    fn detach_array_buffer(
        &mut self,
        buffer: QjsObject,
        key: Option<QjsValue>,
    ) -> Completion<(), QjsTypes> {
        ExecutionContext::detach_array_buffer(self, buffer, key)
    }
    fn clone_array_buffer(
        &mut self,
        source: QjsObject,
        source_byte_offset: u64,
        source_length: u64,
        clone_constructor: QjsObject,
    ) -> Completion<QjsObject, QjsTypes> {
        ExecutionContext::clone_array_buffer(
            self,
            source,
            source_byte_offset,
            source_length,
            clone_constructor,
        )
    }
    fn allocate_shared_array_buffer(
        &mut self,
        constructor: QjsObject,
        byte_length: u64,
    ) -> Completion<QjsObject, QjsTypes> {
        let length = self.number(byte_length as f64);
        self.construct(constructor, &[length], None)
    }
    fn set_host_hooks(&mut self, _hooks: HostHooks<QjsTypes>) {
        // TODO: store the hooks and call them from QuickJS callbacks.
    }
}
