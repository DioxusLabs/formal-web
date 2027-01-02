//! Module records and the loading hook of a Boa context.
//!
//! Boa loads modules itself, through a loader whose future may not stay pending
//! across a job checkpoint. The graph loading in [`crate::modules`] has no such
//! limit, so Boa's loader only reads from and reports to the records kept here.

use std::cell::RefCell;
use std::collections::{HashMap, VecDeque};
use std::future::pending;
use std::path::Path;
use std::pin::pin;
use std::rc::Rc;
use std::task::{self, Poll, Waker};

use boa_engine::builtins::promise::PromiseState;
use boa_engine::context::ContextBuilder;
use boa_engine::job::{Job, JobExecutor, NativeAsyncJob, SimpleJobExecutor};
use boa_engine::module::{
    ImportAttribute, ModuleLoader, ModuleRequest as BoaModuleRequest, Referrer,
    SyntheticModuleInitializer,
};
use boa_engine::object::FunctionObjectBuilder;
use boa_engine::realm::Realm;
use boa_engine::{
    Context, JsData, JsError, JsNativeError, JsResult, JsValue, Module, NativeFunction, Source,
    js_string,
};
use boa_gc::{Finalize, Trace};

use super::engine::context_as_ec;
use super::types::BoaTypes;
use crate::engine::LoadImportedModuleHook;
use crate::modules::load_dynamic_import;
use crate::{ModuleReferrer, ModuleRequest, PromiseResolvers};

/// The hook of a context, kept in the context's data.
pub(super) struct ModuleHook(pub(super) Option<LoadImportedModuleHook<BoaTypes>>);

/// What a referrer requests and has loaded.
#[derive(Default, Trace, Finalize)]
struct Record {
    /// `[[RequestedModules]]`, read from Boa on first use.
    requested: Option<Vec<BoaModuleRequest>>,
    /// `[[LoadedModules]]`
    loaded: HashMap<BoaModuleRequest, Module>,
    /// The modules that stand in for dynamically imported ones.
    deferred: HashMap<BoaModuleRequest, DeferredImport>,
}

#[derive(Trace, Finalize)]
struct DeferredImport {
    module: Module,
    /// The `import()` calls whose promise has not called `then` yet.
    requests: VecDeque<BoaModuleRequest>,
}

/// The records of one realm, kept in the realm's host-defined data.
#[derive(Default, Trace, Finalize, JsData)]
struct RealmModules {
    realm: Record,
    modules: HashMap<Module, Record>,
}

fn with_record<R>(
    referrer: &ModuleReferrer<BoaTypes>,
    operation: impl FnOnce(&mut Record) -> R,
) -> R {
    let realm = match referrer {
        ModuleReferrer::Module(module) => module.realm(),
        ModuleReferrer::Realm(realm) => realm,
    };
    let mut host_defined = realm.host_defined_mut();
    if !host_defined.has::<RealmModules>() {
        host_defined.insert_default::<RealmModules>();
    }
    let state = host_defined
        .get_mut::<RealmModules>()
        .expect("the realm's module records were inserted");
    operation(match referrer {
        ModuleReferrer::Module(module) => state.modules.entry(module.clone()).or_default(),
        ModuleReferrer::Realm(_) => &mut state.realm,
    })
}

fn to_boa_request(request: &ModuleRequest<BoaTypes>) -> BoaModuleRequest {
    let attributes = request
        .attributes
        .iter()
        .map(|(key, value)| {
            let value = value.as_string().unwrap_or_default();
            ImportAttribute::new(key.clone(), value)
        })
        .collect();
    BoaModuleRequest::new(request.specifier.clone(), attributes)
}

fn from_boa_request(request: &BoaModuleRequest) -> ModuleRequest<BoaTypes> {
    ModuleRequest {
        specifier: request.specifier().clone(),
        attributes: request
            .attributes()
            .iter()
            .map(|attribute| {
                let value = JsValue::from(attribute.value().clone());
                (attribute.key().clone(), value)
            })
            .collect(),
    }
}

fn type_error(message: &'static str) -> JsError {
    JsNativeError::typ().with_message(message).into()
}

/// How [`ModuleJobExecutor`] answers the requests of a load it drives.
enum LoadMode {
    /// Records what one module requests.
    Discover(Vec<BoaModuleRequest>),
    /// Hands Boa the modules in the records.
    Serve,
}

struct Load {
    mode: LoadMode,
    jobs: VecDeque<NativeAsyncJob>,
}

/// The module loader of a context, and its job executor: the jobs of a load it
/// drives run without the jobs that script queued.
struct ModuleJobExecutor {
    jobs: Rc<SimpleJobExecutor>,
    load: RefCell<Option<Load>>,
}

impl ModuleJobExecutor {
    fn of(context: &Context) -> JsResult<Rc<Self>> {
        context
            .downcast_job_executor::<Self>()
            .ok_or_else(|| type_error("the context was not built with `context_builder`"))
    }

    fn load(
        &self,
        module: &Module,
        mode: LoadMode,
        context: &mut Context,
    ) -> JsResult<(PromiseState, LoadMode)> {
        let jobs = VecDeque::new();
        self.load.replace(Some(Load { mode, jobs }));
        let promise = module.load(context);
        let result = self.run_load_jobs(&RefCell::new(context));
        let load = self.load.take().expect("the load is in progress");
        result.map(|()| (promise.state(), load.mode))
    }

    fn next_load_job(&self) -> Option<NativeAsyncJob> {
        self.load.borrow_mut().as_mut()?.jobs.pop_front()
    }

    fn run_load_jobs(&self, context: &RefCell<&mut Context>) -> JsResult<()> {
        while let Some(job) = self.next_load_job() {
            let mut waiter = task::Context::from_waker(Waker::noop());
            // A job that stays pending only recorded its request.
            if let Poll::Ready(result) = pin!(job.call(context)).poll(&mut waiter) {
                result?;
            }
        }
        Ok(())
    }
}

impl JobExecutor for ModuleJobExecutor {
    fn enqueue_job(self: Rc<Self>, job: Job, context: &mut Context) {
        match (job, self.load.borrow_mut().as_mut()) {
            (Job::AsyncJob(job), Some(load)) => load.jobs.push_back(job),
            (job, _) => Rc::clone(&self.jobs).enqueue_job(job, context),
        }
    }

    fn run_jobs(self: Rc<Self>, context: &mut Context) -> JsResult<()> {
        Rc::clone(&self.jobs).run_jobs(context)
    }

    async fn run_jobs_async(self: Rc<Self>, context: &RefCell<&mut Context>) -> JsResult<()> {
        Rc::clone(&self.jobs).run_jobs_async(context).await
    }
}

impl ModuleLoader for ModuleJobExecutor {
    async fn load_imported_module(
        self: Rc<Self>,
        referrer: Referrer,
        request: BoaModuleRequest,
        context: &RefCell<&mut Context>,
    ) -> JsResult<Module> {
        let referrer = match referrer {
            Referrer::Module(module) => ModuleReferrer::Module(module),
            Referrer::Realm(realm) => ModuleReferrer::Realm(realm),
            Referrer::Script(script) => ModuleReferrer::Realm(script.realm().clone()),
        };
        match self.load.borrow_mut().as_mut().map(|load| &mut load.mode) {
            Some(LoadMode::Discover(requested)) => requested.push(request),
            Some(LoadMode::Serve) => {
                return with_record(&referrer, |record| record.loaded.get(&request).cloned())
                    .ok_or_else(|| type_error("a requested module is not loaded"));
            }
            None => return Ok(defer_import(referrer, request, &mut context.borrow_mut())),
        }
        pending().await
    }
}

/// Returns a module that Boa can import at once, for an `import()` call whose
/// module is still to be loaded.
///
/// The module exports `then`, so resolving the promise of the call with its
/// namespace passes the promise's resolvers to [`load_dynamic_import`].
fn defer_import(
    referrer: ModuleReferrer<BoaTypes>,
    request: BoaModuleRequest,
    context: &mut Context,
) -> Module {
    // Boa requires one module per key of the referrer's `[[LoadedModules]]`,
    // and leaves the attributes out of the key for scripts and realms.
    let key = match &referrer {
        ModuleReferrer::Module(_) => request.clone(),
        ModuleReferrer::Realm(_) => BoaModuleRequest::from_specifier(request.specifier().clone()),
    };
    let known = with_record(&referrer, |record| {
        if let Some(deferred) = record.deferred.get_mut(&key) {
            deferred.requests.push_back(request.clone());
            return Some(deferred.module.clone());
        }
        // A static import of the same module was loaded before its importer ran.
        let requested = record.requested.as_ref()?.contains(&request);
        requested.then(|| record.loaded.get(&request).cloned())?
    });
    if let Some(module) = known {
        return module;
    }

    let realm = match &referrer {
        ModuleReferrer::Module(module) => module.realm().clone(),
        ModuleReferrer::Realm(realm) => realm.clone(),
    };
    let then = NativeFunction::from_copy_closure_with_captures(
        |_, args, (referrer, key), context| start_deferred_import(referrer, key, args, context),
        (referrer.clone(), key.clone()),
    );
    let then = FunctionObjectBuilder::new(&realm, then).length(2).build();
    let module = Module::synthetic(
        &[js_string!("then")],
        SyntheticModuleInitializer::from_copy_closure_with_captures(
            |module, then, _| module.set_export(&js_string!("then"), then.clone()),
            JsValue::from(then),
        ),
        None,
        Some(realm),
        context,
    );
    let deferred = DeferredImport {
        module: module.clone(),
        requests: VecDeque::from([request]),
    };
    with_record(&referrer, |record| record.deferred.insert(key, deferred));
    module
}

fn start_deferred_import(
    referrer: &ModuleReferrer<BoaTypes>,
    key: &BoaModuleRequest,
    args: &[JsValue],
    context: &mut Context,
) -> JsResult<JsValue> {
    let request = with_record(referrer, |record| {
        record.deferred.get_mut(key)?.requests.pop_front()
    });
    let resolvers = args
        .first()
        .and_then(JsValue::as_object)
        .zip(args.get(1).and_then(JsValue::as_object));
    let (Some(request), Some((resolve, reject))) = (request, resolvers) else {
        return Err(type_error("`then` was not called for an `import()` call"));
    };
    load_dynamic_import(
        context_as_ec(context),
        referrer.clone(),
        from_boa_request(&request),
        PromiseResolvers::new(resolve, reject),
    )
    .map_err(JsError::from_opaque)?;
    Ok(JsValue::undefined())
}

/// A builder for contexts that load modules through
/// [`HostHooks::load_imported_module`](crate::HostHooks::load_imported_module).
pub fn context_builder() -> ContextBuilder {
    let executor = Rc::new(ModuleJobExecutor {
        jobs: Rc::new(SimpleJobExecutor::new()),
        load: RefCell::new(None),
    });
    ContextBuilder::new()
        .job_executor(Rc::clone(&executor))
        .module_loader(executor)
}

pub(super) fn parse_module(
    source: &str,
    url: Option<&str>,
    realm: &Realm,
    context: &mut Context,
) -> JsResult<Module> {
    let source = Source::from_reader(source.as_bytes(), url.map(Path::new));
    Module::parse(source, Some(realm.clone()), context)
}

pub(super) fn requested_modules(
    module: &Module,
    context: &mut Context,
) -> JsResult<Vec<ModuleRequest<BoaTypes>>> {
    let referrer = ModuleReferrer::Module(module.clone());
    let known = with_record(&referrer, |record| record.requested.clone());
    let requested = match known {
        Some(requested) => requested,
        None => {
            let executor = ModuleJobExecutor::of(context)?;
            let (_, mode) = executor.load(module, LoadMode::Discover(Vec::new()), context)?;
            let LoadMode::Discover(requested) = mode else {
                return Err(type_error("the load was replaced"));
            };
            with_record(&referrer, |record| {
                record.requested = Some(requested.clone())
            });
            requested
        }
    };
    Ok(requested.iter().map(from_boa_request).collect())
}

pub(super) fn loaded_module(
    referrer: &ModuleReferrer<BoaTypes>,
    request: &ModuleRequest<BoaTypes>,
) -> Option<Module> {
    let request = to_boa_request(request);
    with_record(referrer, |record| record.loaded.get(&request).cloned())
}

pub(super) fn append_loaded_module(
    referrer: &ModuleReferrer<BoaTypes>,
    request: &ModuleRequest<BoaTypes>,
    module: &Module,
) {
    let request = to_boa_request(request);
    with_record(referrer, |record| {
        record.loaded.insert(request, module.clone())
    });
}

pub(super) fn link_module(module: &Module, context: &mut Context) -> JsResult<()> {
    let executor = ModuleJobExecutor::of(context)?;
    match executor.load(module, LoadMode::Serve, context)?.0 {
        PromiseState::Fulfilled(_) => module.link(context),
        PromiseState::Rejected(reason) => Err(JsError::from_opaque(reason)),
        PromiseState::Pending => Err(type_error("the module graph is not loaded")),
    }
}
