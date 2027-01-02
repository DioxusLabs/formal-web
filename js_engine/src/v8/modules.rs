//! The module records of a V8 realm.

use std::collections::HashMap;
use std::num::NonZeroI32;
use std::rc::Weak;
use std::sync::Arc;

use rusty_v8 as v8;

use super::engine::V8RealmState;
use super::types::V8Types;
use crate::{JsTypes, ModuleRequest};

/// A module record, kept alive by the realm it was parsed in.
#[derive(Clone)]
pub struct V8Module {
    pub(super) isolate_id: u64,
    pub(super) realm_state: Weak<V8RealmState>,
    pub(super) index: usize,
}

impl PartialEq for V8Module {
    fn eq(&self, other: &Self) -> bool {
        self.realm_state.ptr_eq(&other.realm_state) && self.index == other.index
    }
}

impl Eq for V8Module {}

/// The UTF-16 code units of a string.
type CodeUnits = Arc<[u16]>;

/// A specifier with its import attributes.
#[derive(Clone, PartialEq, Eq, Hash)]
pub(super) struct RequestKey {
    pub(super) specifier: CodeUnits,
    pub(super) attributes: Vec<(CodeUnits, CodeUnits)>,
}

impl From<&ModuleRequest<V8Types>> for RequestKey {
    fn from(request: &ModuleRequest<V8Types>) -> Self {
        let attributes = request
            .attributes
            .iter()
            .filter_map(|(key, value)| {
                let value = V8Types::value_as_string(value)?;
                Some((Arc::clone(&key.utf16), value.utf16))
            })
            .collect();
        Self {
            specifier: Arc::clone(&request.specifier.utf16),
            attributes,
        }
    }
}

/// `[[LoadedModules]]`
pub(super) type LoadedModules = HashMap<RequestKey, V8Module>;

#[derive(Clone)]
pub(super) struct ModuleRecord {
    pub(super) module: v8::Global<v8::Module>,
    pub(super) url: Option<String>,
    pub(super) loaded: LoadedModules,
}

#[derive(Clone, Default)]
pub(super) struct RealmModules {
    /// Indexed by [`V8Module::index`].
    pub(super) records: Vec<ModuleRecord>,
    /// The indices of the records with each identity hash.
    indices: HashMap<NonZeroI32, Vec<usize>>,
    /// The modules that the realm's classic scripts imported.
    pub(super) loaded: LoadedModules,
}

impl RealmModules {
    pub(super) fn push(&mut self, identity_hash: NonZeroI32, record: ModuleRecord) -> usize {
        let index = self.records.len();
        self.records.push(record);
        self.indices.entry(identity_hash).or_default().push(index);
        index
    }

    pub(super) fn find(&self, module: v8::Local<'_, v8::Module>) -> Option<&ModuleRecord> {
        self.indices
            .get(&module.get_identity_hash())?
            .iter()
            .map(|index| &self.records[*index])
            .find(|record| record.module == module)
    }
}
