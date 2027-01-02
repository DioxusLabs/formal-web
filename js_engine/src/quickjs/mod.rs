//! QuickJS backend.
//!
//! See `js_engine/src/quickjs/README.md` for the lifetime model and the
//! current gaps.

mod engine;
mod gc;
mod handle;
mod prelude;
mod runtime;
#[cfg(test)]
mod tests;
mod trace;
mod types;

pub use engine::{QjsEngine, QjsRealmJobQueue, create_builtin_fn_with_captures};
pub use gc::{PlatformData, PlatformDataMut, QjsCell, QjsReflector};
pub(crate) use gc::{TracedData, associate_existing_object, cell_new};
pub use runtime::QjsRealm;
pub use trace::Tracer;
pub use types::{QjsBigInt, QjsObject, QjsPropertyKey, QjsString, QjsSymbol, QjsTypes, QjsValue};
