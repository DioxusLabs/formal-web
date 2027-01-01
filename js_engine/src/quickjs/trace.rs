//! Reporting of Rust-held references to QuickJS's cycle collector.
//!
//! QuickJS finds cycles by subtracting every reported reference from its
//! referent's count. Each owned reference must be reported at most once per
//! pass: reporting one twice drives a count below zero and frees a live
//! object, while omitting one keeps its referent alive.

use std::collections::{HashMap, VecDeque};
use std::hash::{BuildHasher, Hash};
use std::rc::Rc;

use rquickjs_sys as qjs;

use crate::gc::{GcCell, GcRootHandle, Trace};
use crate::records::PromiseResolvers;

use super::handle::Handle;
use super::types::{
    QjsBigInt, QjsObject, QjsPropertyKey, QjsString, QjsSymbol, QjsTypes, QjsValue,
};

/// The collector's visitor for one pass over one object.
pub struct Tracer {
    runtime: *mut qjs::JSRuntime,
    mark: qjs::JS_MarkFunc,
}

impl Tracer {
    /// # Safety
    ///
    /// Must be built from the arguments of a class `gc_mark` callback and used
    /// only until that callback returns.
    pub(crate) unsafe fn new(runtime: *mut qjs::JSRuntime, mark: qjs::JS_MarkFunc) -> Self {
        Self { runtime, mark }
    }

    pub(crate) fn mark(&mut self, handle: &Handle) {
        if handle.shared().runtime() != self.runtime {
            crate::fatal_invariant!("traced a value of a different QuickJS runtime");
        }
        // SAFETY: the handle owns one reference to a live value of this
        // runtime (checked above), and the callback is valid for this pass.
        unsafe { qjs::JS_MarkValue(self.runtime, handle.raw(), self.mark) }
    }
}

macro_rules! handle_trace {
    ($($ty:ty),* $(,)?) => {
        $(
            // SAFETY: the type owns exactly one reference.
            unsafe impl Trace for $ty {
                unsafe fn trace(&self, tracer: &mut Tracer) {
                    tracer.mark(&self.0);
                }
            }
        )*
    };
}

handle_trace!(QjsValue, QjsObject, QjsString, QjsSymbol, QjsBigInt);

macro_rules! empty_trace {
    ($($ty:ty),* $(,)?) => {
        $(
            // SAFETY: the type holds no collectable reference.
            unsafe impl Trace for $ty {
                unsafe fn trace(&self, _tracer: &mut Tracer) {}
            }
        )*
    };
}

empty_trace!(
    (),
    bool,
    char,
    u8,
    u16,
    u32,
    u64,
    usize,
    i8,
    i16,
    i32,
    i64,
    isize,
    f32,
    f64,
    String,
    QjsPropertyKey,
);

// SAFETY: a `Cell` holds `Copy` scalars only.
unsafe impl<T: Trace> Trace for Rc<std::cell::Cell<T>> {
    unsafe fn trace(&self, _tracer: &mut Tracer) {}
}

// SAFETY: the handle owns exactly one reference.
unsafe impl Trace for GcRootHandle<QjsTypes> {
    unsafe fn trace(&self, tracer: &mut Tracer) {
        // SAFETY: delegated once.
        unsafe { self.value.trace(tracer) }
    }
}

// SAFETY: both functions are visited once.
unsafe impl Trace for PromiseResolvers<QjsTypes> {
    unsafe fn trace(&self, tracer: &mut Tracer) {
        // SAFETY: delegated once per field.
        unsafe {
            self.resolve.trace(tracer);
            self.reject.trace(tracer);
        }
    }
}

// SAFETY: the cell handle owns one reference to the heap cell, which traces
// its own contents.
unsafe impl<T: Trace + 'static> Trace for GcCell<T> {
    unsafe fn trace(&self, tracer: &mut Tracer) {
        tracer.mark(self.handle());
    }
}

// SAFETY: the contained value is visited once.
unsafe impl<T: Trace> Trace for Option<T> {
    unsafe fn trace(&self, tracer: &mut Tracer) {
        if let Some(value) = self {
            // SAFETY: delegated once.
            unsafe { value.trace(tracer) }
        }
    }
}

macro_rules! sequence_trace {
    ($($ty:ident),*) => {
        $(
            // SAFETY: each element is visited once.
            unsafe impl<T: Trace> Trace for $ty<T> {
                unsafe fn trace(&self, tracer: &mut Tracer) {
                    for item in self {
                        // SAFETY: delegated once per element.
                        unsafe { item.trace(tracer) }
                    }
                }
            }
        )*
    };
}

sequence_trace!(Vec, VecDeque);

// SAFETY: each value is visited once; keys are not traced.
unsafe impl<K: Eq + Hash, V: Trace, S: BuildHasher> Trace for HashMap<K, V, S> {
    unsafe fn trace(&self, tracer: &mut Tracer) {
        for value in self.values() {
            // SAFETY: delegated once per value.
            unsafe { value.trace(tracer) }
        }
    }
}

// SAFETY: the contents are visited only while this is their sole owner. A
// shared `Rc` owns its contents once but is reached once per owner, so its
// contents stay unreported and act as roots.
unsafe impl<T: Trace> Trace for Rc<T> {
    unsafe fn trace(&self, tracer: &mut Tracer) {
        if Rc::strong_count(self) == 1 {
            // SAFETY: the sole owner is visited once.
            unsafe { self.as_ref().trace(tracer) }
        }
    }
}

macro_rules! tuple_trace {
    ($(($t:ident, $i:tt)),*) => {
        // SAFETY: every element is visited once.
        unsafe impl<$($t: Trace),*> Trace for ($($t,)*) {
            unsafe fn trace(&self, tracer: &mut Tracer) {
                $(
                    // SAFETY: delegated once.
                    unsafe { self.$i.trace(tracer) }
                )*
            }
        }
    };
}

tuple_trace!((A, 0), (B, 1));
tuple_trace!((A, 0), (B, 1), (C, 2));
tuple_trace!((A, 0), (B, 1), (C, 2), (D, 3));
tuple_trace!((A, 0), (B, 1), (C, 2), (D, 3), (E, 4));
