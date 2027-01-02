//! `QjsTypes` — the `JsTypes` marker for the QuickJS backend.

use std::hash::{Hash, Hasher};

use rquickjs_sys as qjs;

use crate::{JsTypes, JsTypesWithRealm};

use super::handle::{AtomHandle, Handle};
use super::prelude::{self, Helper};
use super::runtime::{QjsRealm, SharedRuntime};

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct QjsTypes;

macro_rules! handle_type {
    ($($(#[$attr:meta])* $name:ident),* $(,)?) => {
        $(
            $(#[$attr])*
            #[derive(Clone)]
            pub struct $name(pub(crate) Handle);

            impl PartialEq for $name {
                fn eq(&self, other: &Self) -> bool {
                    // SAFETY: both values are live and comparing them runs no
                    // script.
                    unsafe {
                        qjs::JS_IsSameValue(
                            self.0.shared().base_context(),
                            self.0.raw(),
                            other.0.raw(),
                        )
                    }
                }
            }

            impl std::fmt::Debug for $name {
                fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                    write!(formatter, "{}({})", stringify!($name), describe(&self.0))
                }
            }
        )*
    };
}

handle_type!(
    /// Any ECMAScript language value.
    QjsValue,
    /// Any object; the specialized object types of [`JsTypes`] are aliases,
    /// checked when they are downcast.
    QjsObject,
    QjsString,
    QjsSymbol,
    QjsBigInt,
);

impl Eq for QjsString {}
impl Eq for QjsSymbol {}
impl Eq for QjsBigInt {}

impl Hash for QjsString {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.to_utf16().hash(state);
    }
}

/// An ECMAScript property key.
#[derive(Clone)]
pub struct QjsPropertyKey(pub(crate) AtomHandle);

/// A description that runs no script.
fn describe(handle: &Handle) -> String {
    let value = handle.raw();
    // SAFETY: reads only the tag.
    if unsafe { qjs::JS_IsObject(value) } {
        return if prelude::is_error(value) {
            let call = |helper| {
                prelude::call_base(handle.shared(), helper, &[value])
                    .map(|text| QjsString(text.0).to_rust_string())
            };
            call(Helper::DescribeError).unwrap_or_else(|_| String::from("error"))
        } else {
            String::from("object")
        };
    }
    // SAFETY: reads only the tag.
    if unsafe { qjs::JS_IsSymbol(value) } {
        return String::from("symbol");
    }
    string_of_primitive(handle.shared(), value)
}

/// `ToString` of a value that is neither an object nor a symbol.
fn string_of_primitive(shared: SharedRuntime, value: qjs::JSValue) -> String {
    let context = shared.base_context();
    let mut length = 0;
    // SAFETY: the value is live; the returned buffer holds `length` bytes and
    // is released after it is copied.
    unsafe {
        let text = qjs::JS_ToCStringLen(context, &mut length, value);
        assert!(!text.is_null(), "QuickJS string conversion failed");
        let bytes = std::slice::from_raw_parts(text.cast::<u8>(), length);
        let string = String::from_utf8_lossy(bytes).into_owned();
        qjs::JS_FreeCString(context, text);
        string
    }
}

impl QjsString {
    pub(crate) fn to_utf16(&self) -> Vec<u16> {
        let context = self.0.shared().base_context();
        let mut length = 0;
        // SAFETY: the string is live; the returned buffer holds `length` units
        // and is released after it is copied.
        unsafe {
            let units = qjs::JS_ToCStringLenUTF16(context, &mut length, self.0.raw());
            assert!(!units.is_null(), "QuickJS string conversion failed");
            let copy = std::slice::from_raw_parts(units, length as usize).to_vec();
            qjs::JS_FreeCStringUTF16(context, units);
            copy
        }
    }

    pub(crate) fn to_rust_string(&self) -> String {
        String::from_utf16_lossy(&self.to_utf16())
    }
}

impl QjsValue {
    pub(crate) fn is_object(&self) -> bool {
        // SAFETY: reads only the tag.
        unsafe { qjs::JS_IsObject(self.0.raw()) }
    }

    pub fn is_undefined(&self) -> bool {
        QjsTypes::value_is_undefined(self)
    }

    pub fn is_null(&self) -> bool {
        QjsTypes::value_is_null(self)
    }

    pub fn as_object(&self) -> Option<QjsObject> {
        QjsTypes::value_as_object(self)
    }

    pub fn as_string(&self) -> Option<QjsString> {
        QjsTypes::value_as_string(self)
    }

    pub fn display(&self) -> String {
        describe(&self.0)
    }
}

impl From<QjsObject> for QjsValue {
    fn from(object: QjsObject) -> Self {
        Self(object.0)
    }
}

impl PartialEq<&str> for QjsString {
    fn eq(&self, other: &&str) -> bool {
        self.to_rust_string() == *other
    }
}

macro_rules! predicate {
    ($name:ident, $check:ident) => {
        fn $name(object: &QjsObject) -> Option<QjsObject> {
            // SAFETY: the object is live, and the check only reads its class.
            unsafe { qjs::$check(object.0.raw()) }.then(|| object.clone())
        }
    };
}

predicate!(array_buffer, JS_IsArrayBuffer);
predicate!(data_view, JS_IsDataView);
predicate!(promise, JS_IsPromise);
predicate!(map, JS_IsMap);
predicate!(set, JS_IsSet);
predicate!(weak_map, JS_IsWeakMap);
predicate!(weak_set, JS_IsWeakSet);
predicate!(weak_ref, JS_IsWeakRef);

fn class_is(object: &QjsObject, class: qjs::JSClassID) -> bool {
    // SAFETY: the object is live, and the call only reads its class.
    unsafe { qjs::JS_GetClassID(object.0.raw()) == class }
}

/// The primitive inside a wrapper object.
fn wrapped_primitive(object: &QjsObject) -> Option<QjsValue> {
    prelude::call_base(
        object.0.shared(),
        Helper::UnwrapPrimitive,
        &[object.0.raw()],
    )
    .ok()
}

impl JsTypes for QjsTypes {
    type JsString = QjsString;
    type JsSymbol = QjsSymbol;
    type JsBigInt = QjsBigInt;
    type JsValue = QjsValue;
    type JsObject = QjsObject;
    type ArrayBuffer = QjsObject;
    type SharedArrayBuffer = QjsObject;
    type TypedArray = QjsObject;
    type DataView = QjsObject;
    type Promise = QjsObject;
    type Map = QjsObject;
    type Set = QjsObject;
    type WeakMap = QjsObject;
    type WeakSet = QjsObject;
    type WeakRef = QjsObject;
    type Generator = QjsObject;
    type AsyncGenerator = QjsObject;
    type Function = QjsObject;
    type Constructor = QjsObject;
    type PropertyKey = QjsPropertyKey;

    fn object_from_array_buffer(buffer: QjsObject) -> QjsObject {
        buffer
    }
    fn object_from_shared_array_buffer(buffer: QjsObject) -> QjsObject {
        buffer
    }
    fn object_from_typed_array(array: QjsObject) -> QjsObject {
        array
    }
    fn object_from_data_view(view: QjsObject) -> QjsObject {
        view
    }
    fn object_from_promise(promise: QjsObject) -> QjsObject {
        promise
    }
    fn object_from_map(map: QjsObject) -> QjsObject {
        map
    }
    fn object_from_set(set: QjsObject) -> QjsObject {
        set
    }
    fn object_from_function(function: QjsObject) -> QjsObject {
        function
    }
    fn object_from_constructor(constructor: QjsObject) -> QjsObject {
        constructor
    }

    fn value_from_object(object: QjsObject) -> QjsValue {
        QjsValue(object.0)
    }
    fn value_from_symbol(symbol: QjsSymbol) -> QjsValue {
        QjsValue(symbol.0)
    }
    fn value_from_bigint(bigint: QjsBigInt) -> QjsValue {
        QjsValue(bigint.0)
    }

    fn value_as_object(value: &QjsValue) -> Option<QjsObject> {
        value.is_object().then(|| QjsObject(value.0.clone()))
    }
    fn value_as_string(value: &QjsValue) -> Option<QjsString> {
        // SAFETY: reads only the tag.
        unsafe { qjs::JS_IsString(value.0.raw()) }.then(|| QjsString(value.0.clone()))
    }
    fn value_as_symbol(value: &QjsValue) -> Option<QjsSymbol> {
        // SAFETY: reads only the tag.
        unsafe { qjs::JS_IsSymbol(value.0.raw()) }.then(|| QjsSymbol(value.0.clone()))
    }
    fn value_as_number(value: &QjsValue) -> Option<f64> {
        let value = value.0.raw();
        // SAFETY: each payload is read only after its tag is checked.
        unsafe {
            if qjs::JS_IsInt(value) {
                Some(f64::from(qjs::JS_VALUE_GET_INT(value)))
            } else if qjs::JS_IsNumber(value) {
                Some(qjs::JS_VALUE_GET_FLOAT64(value))
            } else {
                None
            }
        }
    }
    fn value_as_bool(value: &QjsValue) -> Option<bool> {
        let value = value.0.raw();
        // SAFETY: the payload is read only after its tag is checked.
        unsafe { qjs::JS_IsBool(value).then(|| qjs::JS_VALUE_GET_BOOL(value)) }
    }
    fn value_as_bigint(value: &QjsValue) -> Option<QjsBigInt> {
        // SAFETY: reads only the tag.
        unsafe { qjs::JS_IsBigInt(value.0.raw()) }.then(|| QjsBigInt(value.0.clone()))
    }
    fn value_is_undefined(value: &QjsValue) -> bool {
        // SAFETY: reads only the tag.
        unsafe { qjs::JS_IsUndefined(value.0.raw()) }
    }
    fn value_is_null(value: &QjsValue) -> bool {
        // SAFETY: reads only the tag.
        unsafe { qjs::JS_IsNull(value.0.raw()) }
    }

    fn object_as_array_buffer(object: &QjsObject) -> Option<QjsObject> {
        array_buffer(object)
            .filter(|_| !class_is(object, object.0.shared().native_classes.shared_array_buffer))
    }
    fn object_as_shared_array_buffer(object: &QjsObject) -> Option<QjsObject> {
        class_is(object, object.0.shared().native_classes.shared_array_buffer)
            .then(|| object.clone())
    }
    fn object_as_typed_array(object: &QjsObject) -> Option<QjsObject> {
        // SAFETY: the object is live, and the call only reads its class.
        (unsafe { qjs::JS_GetTypedArrayType(object.0.raw()) } >= 0).then(|| object.clone())
    }
    fn object_as_data_view(object: &QjsObject) -> Option<QjsObject> {
        data_view(object)
    }
    fn object_as_promise(object: &QjsObject) -> Option<QjsObject> {
        promise(object)
    }
    fn object_as_function(object: &QjsObject) -> Option<QjsObject> {
        // SAFETY: the object is live, and the call only reads its class.
        unsafe { qjs::JS_IsFunction(object.0.shared().base_context(), object.0.raw()) }
            .then(|| object.clone())
    }
    fn object_as_constructor(object: &QjsObject) -> Option<QjsObject> {
        // SAFETY: the object is live, and the call only reads its flags.
        unsafe { qjs::JS_IsConstructor(object.0.shared().base_context(), object.0.raw()) }
            .then(|| object.clone())
    }
    fn object_as_map(object: &QjsObject) -> Option<QjsObject> {
        map(object)
    }
    fn object_as_set(object: &QjsObject) -> Option<QjsObject> {
        set(object)
    }
    fn object_as_weak_map(object: &QjsObject) -> Option<QjsObject> {
        weak_map(object)
    }
    fn object_as_weak_set(object: &QjsObject) -> Option<QjsObject> {
        weak_set(object)
    }
    fn object_as_weak_ref(object: &QjsObject) -> Option<QjsObject> {
        weak_ref(object)
    }
    fn object_as_generator(object: &QjsObject) -> Option<QjsObject> {
        class_is(object, object.0.shared().native_classes.generator).then(|| object.clone())
    }
    fn object_as_async_generator(object: &QjsObject) -> Option<QjsObject> {
        class_is(object, object.0.shared().native_classes.async_generator).then(|| object.clone())
    }

    fn object_is_boolean_wrapper(object: &QjsObject) -> bool {
        class_is(object, object.0.shared().native_classes.boolean)
    }
    fn object_is_number_wrapper(object: &QjsObject) -> bool {
        class_is(object, object.0.shared().native_classes.number)
    }
    fn object_is_string_wrapper(object: &QjsObject) -> bool {
        class_is(object, object.0.shared().native_classes.string)
    }
    fn object_is_bigint_wrapper(object: &QjsObject) -> bool {
        class_is(object, object.0.shared().native_classes.bigint)
    }
    fn object_is_date(object: &QjsObject) -> bool {
        // SAFETY: the object is live, and the call only reads its class.
        unsafe { qjs::JS_IsDate(object.0.raw()) }
    }
    fn object_is_regexp(object: &QjsObject) -> bool {
        // SAFETY: the object is live, and the call only reads its class.
        unsafe { qjs::JS_IsRegExp(object.0.raw()) }
    }
    fn object_is_error(object: &QjsObject) -> bool {
        prelude::is_error(object.0.raw())
    }

    fn boolean_wrapper_data(object: &QjsObject) -> Option<bool> {
        Self::object_is_boolean_wrapper(object)
            .then(|| wrapped_primitive(object))?
            .and_then(|value| Self::value_as_bool(&value))
    }
    fn number_wrapper_data(object: &QjsObject) -> Option<f64> {
        Self::object_is_number_wrapper(object)
            .then(|| wrapped_primitive(object))?
            .and_then(|value| Self::value_as_number(&value))
    }
    fn string_wrapper_data(object: &QjsObject) -> Option<QjsString> {
        Self::object_is_string_wrapper(object)
            .then(|| wrapped_primitive(object))?
            .and_then(|value| Self::value_as_string(&value))
    }
    fn bigint_wrapper_data(object: &QjsObject) -> Option<QjsBigInt> {
        Self::object_is_bigint_wrapper(object)
            .then(|| wrapped_primitive(object))?
            .and_then(|value| Self::value_as_bigint(&value))
    }
}

impl JsTypesWithRealm for QjsTypes {
    type Realm = QjsRealm;
}
