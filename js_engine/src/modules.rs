//! <https://tc39.es/ecma262/#sec-modules>

use std::cell::{Cell, RefCell};
use std::rc::Rc;

#[cfg(feature = "boa")]
use crate::boa::create_builtin_fn_with_captures;
#[cfg(feature = "v8")]
use crate::v8::create_builtin_fn_with_captures;
use crate::{
    Completion, ExecutionContext, JsTypesWithRealm, ModuleReferrer, ModuleRequest, PromiseResolvers,
};

/// <https://tc39.es/ecma262/#graphloadingstate-record>
pub(crate) struct GraphLoadingState<T: JsTypesWithRealm> {
    promise_capability: PromiseResolvers<T>,
    is_loading: Cell<bool>,
    pending_modules_count: Cell<usize>,
    visited: RefCell<Vec<T::Module>>,
}

/// The payload of one load request, which the host passes unchanged to
/// [`finish_loading_imported_module`].
///
/// It keeps the importing promise alive, so a host that abandons a request
/// drops it.
pub struct ModuleLoadPayload<T: JsTypesWithRealm>(Payload<T>);

enum Payload<T: JsTypesWithRealm> {
    GraphLoadingState(Rc<GraphLoadingState<T>>),
    PromiseCapability(PromiseResolvers<T>),
}

/// <https://tc39.es/ecma262/#sec-AllImportAttributesSupported>
fn all_import_attributes_supported<T: JsTypesWithRealm>(
    ec: &mut dyn ExecutionContext<T>,
    attributes: &[(T::JsString, T::JsValue)],
) -> bool {
    // Step 1: Let supported be HostGetSupportedImportAttributes().
    // Note: HTML supports the single attribute "type".
    let supported = ec.js_string_from_str("type");

    // Step 2: For each ImportAttribute Record attr of attrs, do
    // Step 2.a: If supported does not contain attr.[[Key]], return false.
    // Step 3: Return true.
    attributes.iter().all(|(key, _)| *key == supported)
}

/// <https://tc39.es/ecma262/#sec-LoadRequestedModules>
pub fn load_requested_modules<T: JsTypesWithRealm>(
    ec: &mut dyn ExecutionContext<T>,
    module: &T::Module,
) -> Completion<T::Promise, T> {
    // Step 1: If hostDefined is not present, set hostDefined to empty.
    // Note: hostDefined is not supported.

    // Step 2: Let promiseCapability be ! NewPromiseCapability(%Promise%).
    let (promise, promise_capability) = ec.new_promise_pending()?;

    // Step 3: Let state be the GraphLoadingState Record { [[IsLoading]]: true, [[PendingModulesCount]]: 1, [[Visited]]: « », [[PromiseCapability]]: promiseCapability, [[HostDefined]]: hostDefined }.
    let state = Rc::new(GraphLoadingState {
        promise_capability,
        is_loading: Cell::new(true),
        pending_modules_count: Cell::new(1),
        visited: RefCell::new(Vec::new()),
    });

    // Step 4: Perform InnerModuleLoading(state, module).
    inner_module_loading(ec, &state, module)?;

    // Step 5: Return promiseCapability.[[Promise]].
    T::value_as_object(&promise)
        .and_then(|promise| T::object_as_promise(&promise))
        .ok_or_else(|| ec.new_type_error("NewPromiseCapability returned no promise"))
}

/// <https://tc39.es/ecma262/#sec-InnerModuleLoading>
fn inner_module_loading<T: JsTypesWithRealm>(
    ec: &mut dyn ExecutionContext<T>,
    state: &Rc<GraphLoadingState<T>>,
    module: &T::Module,
) -> Completion<(), T> {
    // Step 1: Assert: state.[[IsLoading]] is true.
    assert!(state.is_loading.get(), "the module graph is not loading");

    // Step 2: If module is a Cyclic Module Record, module.[[Status]] is new, and state.[[Visited]] does not contain module, then
    // Note: [[Status]] is not tracked. Visiting a module whose graph is loaded
    // requests nothing from the host.
    if !state.visited.borrow().contains(module) {
        // Step 2.a: Append module to state.[[Visited]].
        state.visited.borrow_mut().push(module.clone());

        // Step 2.b: Let requestedModulesCount be the number of elements in module.[[RequestedModules]].
        let requested_modules = ec.requested_modules(module)?;
        let requested_modules_count = requested_modules.len();

        // Step 2.c: Set state.[[PendingModulesCount]] to state.[[PendingModulesCount]] + requestedModulesCount.
        state
            .pending_modules_count
            .set(state.pending_modules_count.get() + requested_modules_count);

        // Step 2.d: For each ModuleRequest Record request of module.[[RequestedModules]], do
        let referrer = ModuleReferrer::Module(module.clone());
        for request in requested_modules {
            // Step 2.d.i: If AllImportAttributesSupported(request.[[Attributes]]) is false, then
            if !all_import_attributes_supported(ec, &request.attributes) {
                // Step 2.d.i.1: Let error be ThrowCompletion(a newly created SyntaxError object).
                let error = Err(ec.new_syntax_error("unsupported import attribute"));

                // Step 2.d.i.2: Perform ContinueModuleLoading(state, error).
                continue_module_loading(ec, state, error)?;
            }
            // Step 2.d.ii: Else if module.[[LoadedModules]] contains a LoadedModuleRequest Record record such that ModuleRequestsEqual(record, request) is true, then
            else if let Some(loaded) = ec.loaded_module(&referrer, &request) {
                // Step 2.d.ii.1: Perform InnerModuleLoading(state, record.[[Module]]).
                inner_module_loading(ec, state, &loaded)?;
            }
            // Step 2.d.iii: Else,
            else {
                // Step 2.d.iii.1: Perform HostLoadImportedModule(module, request, state.[[HostDefined]], state).
                let payload = ModuleLoadPayload(Payload::GraphLoadingState(Rc::clone(state)));
                host_load_imported_module(ec, referrer.clone(), request, payload)?;
            }

            // Step 2.d.iv: If state.[[IsLoading]] is false, return unused.
            if !state.is_loading.get() {
                return Ok(());
            }
        }
    }

    // Step 3: Assert: state.[[PendingModulesCount]] ≥ 1.
    let pending_modules_count = state.pending_modules_count.get();
    assert!(pending_modules_count >= 1, "no module load is pending");

    // Step 4: Set state.[[PendingModulesCount]] to state.[[PendingModulesCount]] - 1.
    state.pending_modules_count.set(pending_modules_count - 1);

    // Step 5: If state.[[PendingModulesCount]] = 0, then
    if state.pending_modules_count.get() == 0 {
        // Step 5.a: Set state.[[IsLoading]] to false.
        state.is_loading.set(false);

        // Step 5.c: Perform ! Call(state.[[PromiseCapability]].[[Resolve]], undefined, « undefined »).
        let undefined = ec.value_undefined();
        state.promise_capability.resolve(undefined, ec)?;
    }

    // Step 6: Return unused.
    Ok(())
}

/// <https://tc39.es/ecma262/#sec-ContinueModuleLoading>
fn continue_module_loading<T: JsTypesWithRealm>(
    ec: &mut dyn ExecutionContext<T>,
    state: &Rc<GraphLoadingState<T>>,
    module_completion: Completion<T::Module, T>,
) -> Completion<(), T> {
    // Step 1: If state.[[IsLoading]] is false, return unused.
    if !state.is_loading.get() {
        return Ok(());
    }

    match module_completion {
        // Step 2: If moduleCompletion is a normal completion, then
        Ok(module) => {
            // Step 2.a: Perform InnerModuleLoading(state, moduleCompletion.[[Value]]).
            inner_module_loading(ec, state, &module)?;
        }
        // Step 3: Else,
        Err(error) => {
            // Step 3.a: Set state.[[IsLoading]] to false.
            state.is_loading.set(false);

            // Step 3.b: Perform ! Call(state.[[PromiseCapability]].[[Reject]], undefined, « moduleCompletion.[[Value]] »).
            state.promise_capability.reject(error, ec)?;
        }
    }

    // Step 4: Return unused.
    Ok(())
}

/// <https://tc39.es/ecma262/#sec-HostLoadImportedModule>
///
/// Note: the embedder implements this through
/// [`HostHooks::load_imported_module`](crate::HostHooks::load_imported_module).
pub(crate) fn host_load_imported_module<T: JsTypesWithRealm>(
    ec: &mut dyn ExecutionContext<T>,
    referrer: ModuleReferrer<T>,
    module_request: ModuleRequest<T>,
    payload: ModuleLoadPayload<T>,
) -> Completion<(), T> {
    if let Some(hook) = ec.load_imported_module_hook() {
        hook(ec, referrer, module_request, payload);
        return Ok(());
    }
    let error = Err(ec.new_type_error("the host does not load modules"));
    finish_loading_imported_module(ec, &referrer, &module_request, payload, error)
}

/// Loads the module of an `import()` call and settles `promise_capability`.
pub(crate) fn load_dynamic_import<T: JsTypesWithRealm>(
    ec: &mut dyn ExecutionContext<T>,
    referrer: ModuleReferrer<T>,
    module_request: ModuleRequest<T>,
    promise_capability: PromiseResolvers<T>,
) -> Completion<(), T> {
    if !all_import_attributes_supported(ec, &module_request.attributes) {
        let error = ec.new_type_error("unsupported import attribute");
        promise_capability.reject(error, ec)?;
        return Ok(());
    }
    let payload = ModuleLoadPayload(Payload::PromiseCapability(promise_capability));
    host_load_imported_module(ec, referrer, module_request, payload)
}

/// <https://tc39.es/ecma262/#sec-FinishLoadingImportedModule>
pub fn finish_loading_imported_module<T: JsTypesWithRealm>(
    ec: &mut dyn ExecutionContext<T>,
    referrer: &ModuleReferrer<T>,
    module_request: &ModuleRequest<T>,
    payload: ModuleLoadPayload<T>,
    result: Completion<T::Module, T>,
) -> Completion<(), T> {
    // Step 1: If result is a normal completion, then
    if let Ok(module) = &result {
        // Step 1.a: If referrer.[[LoadedModules]] contains a LoadedModuleRequest Record record such that ModuleRequestsEqual(record, moduleRequest) is true, then
        if let Some(loaded) = ec.loaded_module(referrer, module_request) {
            // Step 1.a.i: Assert: record.[[Module]] and result.[[Value]] are the same Module Record.
            assert!(
                loaded == *module,
                "the host loaded two modules for one request"
            );
        }
        // Step 1.b: Else,
        else {
            // Step 1.b.i: Append the LoadedModuleRequest Record { [[Specifier]]: moduleRequest.[[Specifier]], [[Attributes]]: moduleRequest.[[Attributes]], [[Module]]: result.[[Value]] } to referrer.[[LoadedModules]].
            ec.append_loaded_module(referrer, module_request, module);
        }
    }

    match payload.0 {
        // Step 2: If payload is a GraphLoadingState Record, then
        Payload::GraphLoadingState(state) => {
            // Step 2.a: Perform ContinueModuleLoading(payload, result).
            continue_module_loading(ec, &state, result)
        }
        // Step 3: Else,
        Payload::PromiseCapability(promise_capability) => {
            // Step 3.a: Perform ContinueDynamicImport(payload, result).
            continue_dynamic_import(ec, promise_capability, result)
        }
    }
}

/// <https://tc39.es/ecma262/#sec-ContinueDynamicImport>
fn continue_dynamic_import<T: JsTypesWithRealm>(
    ec: &mut dyn ExecutionContext<T>,
    promise_capability: PromiseResolvers<T>,
    module_completion: Completion<T::Module, T>,
) -> Completion<(), T> {
    // Step 1: If moduleCompletion is an abrupt completion, then
    // Step 2: Let module be moduleCompletion.[[Value]].
    let module = match module_completion {
        Ok(module) => module,
        Err(error) => {
            // Step 1.a: Perform ! Call(promiseCapability.[[Reject]], undefined, « moduleCompletion.[[Value]] »).
            promise_capability.reject(error, ec)?;

            // Step 1.b: Return unused.
            return Ok(());
        }
    };

    // Step 3: Let loadPromise be module.LoadRequestedModules().
    let load_promise = load_requested_modules(ec, &module)?;

    // Step 4: Let rejectedClosure be a new Abstract Closure with parameters (reason) that captures promiseCapability and performs the following steps when called:
    // Step 5: Let onRejected be CreateBuiltinFunction(rejectedClosure, 1, "", « »).
    let name = ec.property_key_from_str("");
    let on_rejected = create_builtin_fn_with_captures(
        ec,
        promise_capability.reject.clone(),
        |args, _, reject, ec| {
            // Step 4.a: Perform ! Call(promiseCapability.[[Reject]], undefined, « reason »).
            let undefined = ec.value_undefined();
            ec.call(reject, &undefined, args)?;

            // Step 4.b: Return NormalCompletion(undefined).
            Ok(ec.value_undefined())
        },
        1,
        name,
        false,
    );

    // Step 6: Let linkAndEvaluateClosure be a new Abstract Closure with no parameters that captures module, promiseCapability, and onRejected and performs the following steps when called:
    // Step 7: Let linkAndEvaluate be CreateBuiltinFunction(linkAndEvaluateClosure, 0, "", « »).
    let name = ec.property_key_from_str("");
    let link_and_evaluate = create_builtin_fn_with_captures(
        ec,
        (
            module,
            promise_capability.resolve.clone(),
            promise_capability.reject.clone(),
            T::object_from_function(on_rejected.clone()),
        ),
        |_, _, (module, resolve, reject, on_rejected), ec| {
            // Step 6.a: Let link be Completion(module.Link()).
            // Step 6.b: If link is an abrupt completion, then
            if let Err(error) = ec.link_module(module) {
                // Step 6.b.i: Perform ! Call(promiseCapability.[[Reject]], undefined, « link.[[Value]] »).
                let undefined = ec.value_undefined();
                ec.call(reject, &undefined, &[error])?;

                // Step 6.b.ii: Return NormalCompletion(undefined).
                return Ok(ec.value_undefined());
            }

            // Step 6.c: Let evaluatePromise be module.Evaluate().
            let evaluate_promise = ec.evaluate_module(module)?;

            // Step 6.d: Let fulfilledClosure be a new Abstract Closure with no parameters that captures module and promiseCapability and performs the following steps when called:
            // Step 6.e: Let onFulfilled be CreateBuiltinFunction(fulfilledClosure, 0, "", « »).
            let name = ec.property_key_from_str("");
            let on_fulfilled = create_builtin_fn_with_captures(
                ec,
                (module.clone(), resolve.clone()),
                |_, _, (module, resolve), ec| {
                    // Step 6.d.i: Let namespace be GetModuleNamespace(module).
                    let namespace = T::value_from_object(ec.get_module_namespace(module)?);

                    // Step 6.d.ii: Perform ! Call(promiseCapability.[[Resolve]], undefined, « namespace »).
                    let undefined = ec.value_undefined();
                    ec.call(resolve, &undefined, &[namespace])?;

                    // Step 6.d.iii: Return NormalCompletion(undefined).
                    Ok(ec.value_undefined())
                },
                0,
                name,
                false,
            );

            // Step 6.f: Perform PerformPromiseThen(evaluatePromise, onFulfilled, onRejected).
            let on_rejected = T::object_as_function(on_rejected);
            ec.perform_promise_then(evaluate_promise, Some(on_fulfilled), on_rejected, None)?;

            // Step 6.g: Return unused.
            Ok(ec.value_undefined())
        },
        0,
        name,
        false,
    );

    // Step 8: Perform PerformPromiseThen(loadPromise, linkAndEvaluate, onRejected).
    ec.perform_promise_then(
        load_promise,
        Some(link_and_evaluate),
        Some(on_rejected),
        None,
    )?;

    // Step 9: Return unused.
    Ok(())
}
