//! Counted references to QuickJS values and atoms.

use rquickjs_sys as qjs;

use super::runtime::SharedRuntime;

/// One owned reference to a QuickJS value.
///
/// Holding a handle keeps its referent alive. A handle stored inside traced
/// storage is reported to the cycle collector by `Trace`, which subtracts
/// exactly this reference; an unreported handle acts as a root.
pub(crate) struct Handle {
    shared: SharedRuntime,
    value: qjs::JSValue,
}

fn is_counted(value: qjs::JSValue) -> bool {
    // SAFETY: reads only the tag of the value.
    unsafe { qjs::JS_VALUE_HAS_REF_COUNT(value) }
}

impl Handle {
    /// # Safety
    ///
    /// `value` must belong to `shared`'s runtime, and the caller must own one
    /// reference to it, which this handle takes over.
    pub(crate) unsafe fn from_owned(shared: SharedRuntime, value: qjs::JSValue) -> Self {
        if is_counted(value) {
            shared.handle_created();
        }
        Self { shared, value }
    }

    /// # Safety
    ///
    /// `value` must be a live value of `shared`'s runtime.
    pub(crate) unsafe fn from_borrowed(shared: SharedRuntime, value: qjs::JSValue) -> Self {
        // SAFETY: the caller guarantees `value` is live; the duplicated
        // reference is owned by the new handle.
        unsafe { Self::from_owned(shared, qjs::JS_DupValueRT(shared.runtime(), value)) }
    }

    pub(crate) fn raw(&self) -> qjs::JSValue {
        self.value
    }

    pub(crate) fn shared(&self) -> SharedRuntime {
        self.shared
    }

    /// Returns an additional reference, owned by the caller.
    pub(crate) fn to_owned_raw(&self) -> qjs::JSValue {
        // SAFETY: this handle keeps `value` live.
        unsafe { qjs::JS_DupValueRT(self.shared.runtime(), self.value) }
    }

    pub(crate) fn address(&self) -> usize {
        assert!(is_counted(self.value), "address of an unboxed value");
        // SAFETY: counted values carry a pointer payload.
        unsafe { qjs::JS_VALUE_GET_PTR(self.value) as usize }
    }
}

impl Clone for Handle {
    fn clone(&self) -> Self {
        // SAFETY: this handle keeps `value` live.
        unsafe { Self::from_borrowed(self.shared, self.value) }
    }
}

impl Drop for Handle {
    fn drop(&mut self) {
        if is_counted(self.value) {
            let (shared, value) = (self.shared, self.value);
            // SAFETY: this handle owns one reference, released exactly once.
            shared.handle_dropped(|| unsafe { qjs::JS_FreeValueRT(shared.runtime(), value) });
        }
    }
}

/// One owned reference to a QuickJS atom.
pub(crate) struct AtomHandle {
    shared: SharedRuntime,
    atom: qjs::JSAtom,
}

impl AtomHandle {
    /// # Safety
    ///
    /// The caller must own one reference to `atom`, which this handle takes
    /// over.
    pub(crate) unsafe fn from_owned(shared: SharedRuntime, atom: qjs::JSAtom) -> Self {
        shared.handle_created();
        Self { shared, atom }
    }

    pub(crate) fn raw(&self) -> qjs::JSAtom {
        self.atom
    }
}

impl Clone for AtomHandle {
    fn clone(&self) -> Self {
        // SAFETY: this handle keeps the atom live, and the duplicate is owned
        // by the clone.
        unsafe {
            Self::from_owned(
                self.shared,
                qjs::JS_DupAtom(self.shared.base_context(), self.atom),
            )
        }
    }
}

impl Drop for AtomHandle {
    fn drop(&mut self) {
        let (shared, atom) = (self.shared, self.atom);
        // SAFETY: this handle owns one reference, released exactly once.
        shared.handle_dropped(|| unsafe { qjs::JS_FreeAtomRT(shared.runtime(), atom) });
    }
}
