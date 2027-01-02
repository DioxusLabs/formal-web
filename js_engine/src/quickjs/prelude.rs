//! Helper functions written in JavaScript and evaluated once per realm.

use rquickjs_sys as qjs;

use crate::Completion;

use super::handle::Handle;
use super::runtime::{NativeClassIds, SharedRuntime};
use super::types::{QjsTypes, QjsValue};

const SOURCE: &std::ffi::CStr = c_include();

const fn c_include() -> &'static std::ffi::CStr {
    match std::ffi::CStr::from_bytes_with_nul(concat!(include_str!("prelude.js"), "\0").as_bytes())
    {
        Ok(source) => source,
        Err(_) => panic!("prelude.js contains a NUL byte"),
    }
}

macro_rules! helpers {
    ($($variant:ident = $name:literal),* $(,)?) => {
        /// A function of `prelude.js`, numbered by its place in the helper array.
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub(crate) enum Helper {
            $($variant),*
        }

        const NAMES: &[&std::ffi::CStr] = &[$($name),*];
    };
}

helpers! {
    ToPrimitive = c"toPrimitive",
    ToBigInt = c"toBigInt",
    StringToBigInt = c"stringToBigInt",
    IsArray = c"isArray",
    ReflectSet = c"reflectSet",
    SetPrototypeOf = c"setPrototypeOf",
    SetIntegrity = c"setIntegrity",
    TestIntegrity = c"testIntegrity",
    SpeciesConstructor = c"speciesConstructor",
    AsyncFromSync = c"asyncFromSync",
    IsResizable = c"isResizable",
    TypedArrayBuffer = c"typedArrayBuffer",
    TypedArrayOffset = c"typedArrayOffset",
    TypedArrayLength = c"typedArrayLength",
    NewTypedArray = c"newTypedArray",
    DataViewBuffer = c"dataViewBuffer",
    DataViewOffset = c"dataViewOffset",
    DataViewLength = c"dataViewLength",
    NewDataView = c"newDataView",
    DateValue = c"dateValue",
    RegExpSource = c"regExpSource",
    RegExpFlags = c"regExpFlags",
    RegExpCreate = c"regExpCreate",
    RegExpExec = c"regExpExec",
    MapEntries = c"mapEntries",
    MapSet = c"mapSet",
    SetValues = c"setValues",
    SetAdd = c"setAdd",
    PromiseResolve = c"promiseResolve",
    PromiseCapability = c"promiseCapability",
    WellKnownSymbol = c"wellKnownSymbol",
    NewError = c"newError",
    DescribeError = c"describeError",
    CreateProxy = c"createProxy",
    CreateWeakRef = c"createWeakRef",
    DerefWeakRef = c"derefWeakRef",
    UnwrapPrimitive = c"unwrapPrimitive",
    Intrinsics = c"intrinsics",
    NativeClassSamples = c"nativeClassSamples",
}

/// Evaluates the helpers in `context` and returns an owned array of them.
pub(crate) fn evaluate(context: *mut qjs::JSContext) -> qjs::JSValue {
    let source = SOURCE.to_bytes();
    let mut options = qjs::JSEvalOptions {
        version: qjs::JS_EVAL_OPTIONS_VERSION as i32,
        eval_flags: qjs::JS_EVAL_TYPE_GLOBAL as i32,
        filename: c"js_engine:prelude".as_ptr(),
        line_num: 1,
    };
    // SAFETY: the context is live and the source is NUL-terminated at
    // `source.len()`. Each property value is moved into the array.
    unsafe {
        let table = qjs::JS_Eval2(context, SOURCE.as_ptr(), source.len() as _, &mut options);
        if qjs::JS_IsException(table) {
            let error = qjs::JS_GetException(context);
            let text = qjs::JS_ToCString(context, error);
            let message = if text.is_null() {
                String::from("unknown error")
            } else {
                std::ffi::CStr::from_ptr(text)
                    .to_string_lossy()
                    .into_owned()
            };
            panic!("QuickJS helpers failed to evaluate: {message}");
        }
        let helpers = qjs::JS_NewArray(context);
        for (index, name) in NAMES.iter().enumerate() {
            let function = qjs::JS_GetPropertyStr(context, table, name.as_ptr());
            assert!(
                qjs::JS_IsFunction(context, function),
                "missing QuickJS helper {name:?}"
            );
            let status = qjs::JS_SetPropertyUint32(context, helpers, index as u32, function);
            assert_eq!(status, 1, "QuickJS helper array assignment failed");
        }
        qjs::JS_FreeValue(context, table);
        helpers
    }
}

/// Calls a helper, returning an owned result or the thrown value.
///
/// # Safety
///
/// `context` must be live, `helpers` must be its helper array, and `args` must
/// be live values of its runtime.
pub(crate) unsafe fn call_raw(
    context: *mut qjs::JSContext,
    helpers: qjs::JSValue,
    helper: Helper,
    args: &[qjs::JSValue],
) -> Result<qjs::JSValue, qjs::JSValue> {
    // SAFETY: guaranteed by the caller; QuickJS does not write through `argv`.
    unsafe {
        let function = qjs::JS_GetPropertyUint32(context, helpers, helper as u32);
        // A getter helper reads its receiver from the first argument, so every
        // helper is called without one.
        let result = qjs::JS_Call(
            context,
            function,
            qjs::JS_UNDEFINED,
            args.len() as i32,
            args.as_ptr().cast_mut(),
        );
        qjs::JS_FreeValue(context, function);
        if qjs::JS_IsException(result) {
            Err(qjs::JS_GetException(context))
        } else {
            Ok(result)
        }
    }
}

/// Calls a helper outside any realm.
pub(crate) fn call_base(
    shared: SharedRuntime,
    helper: Helper,
    args: &[qjs::JSValue],
) -> Completion<QjsValue, QjsTypes> {
    // SAFETY: the base context and its helpers live as long as `shared`;
    // callers pass values held by handles. Results are owned.
    unsafe {
        call_raw(shared.base_context(), shared.base_helpers(), helper, args)
            .map(|value| QjsValue(Handle::from_owned(shared, value)))
            .map_err(|error| QjsValue(Handle::from_owned(shared, error)))
    }
}

pub(crate) fn is_error(value: qjs::JSValue) -> bool {
    // SAFETY: reads only the value's class.
    unsafe { qjs::JS_IsError(value) }
}

pub(crate) fn native_class_ids(
    context: *mut qjs::JSContext,
    helpers: qjs::JSValue,
) -> NativeClassIds {
    // SAFETY: the context and helpers were just created, and each sample is
    // released after its class is read.
    unsafe {
        let Ok(samples) = call_raw(context, helpers, Helper::NativeClassSamples, &[]) else {
            panic!("QuickJS class samples failed to evaluate");
        };
        let class = |index| {
            let sample = qjs::JS_GetPropertyUint32(context, samples, index);
            let class = qjs::JS_GetClassID(sample);
            qjs::JS_FreeValue(context, sample);
            class
        };
        let ids = NativeClassIds {
            boolean: class(0),
            number: class(1),
            string: class(2),
            bigint: class(3),
            shared_array_buffer: class(4),
            generator: class(5),
            async_generator: class(6),
        };
        qjs::JS_FreeValue(context, samples);
        ids
    }
}
