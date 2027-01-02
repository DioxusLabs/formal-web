//! Module loading against a host that completes each request when told to.

use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::Rc;

#[cfg(feature = "boa")]
use crate::boa::{BoaContext as Engine, BoaTypes as Types};
#[cfg(feature = "v8")]
use crate::v8::{V8Engine as Engine, V8Types as Types};
use crate::{
    Completion, EcmascriptHost, ExecutionContext, HostHooks, JsEngine, JsTypes, JsTypesWithRealm,
    ModuleLoadPayload, ModuleReferrer, ModuleRequest, PromiseState, finish_loading_imported_module,
    load_requested_modules,
};

type Module = <Types as JsTypesWithRealm>::Module;
type Value = <Types as JsTypes>::JsValue;

struct Request {
    url: String,
    referrer: ModuleReferrer<Types>,
    request: ModuleRequest<Types>,
    payload: ModuleLoadPayload<Types>,
}

struct Host {
    engine: Engine,
    sources: HashMap<String, String>,
    modules: HashMap<String, Module>,
    requests: Rc<RefCell<Vec<Request>>>,
}

/// Resolves `./` and `../` specifiers against the directory of `base`.
fn resolve(base: &str, specifier: &str) -> String {
    let mut path: Vec<&str> = base.split('/').collect();
    path.pop();
    for segment in specifier.split('/') {
        match segment {
            "." => {}
            ".." => {
                path.pop();
            }
            segment => path.push(segment),
        }
    }
    path.join("/")
}

impl Host {
    fn new(sources: &[(&str, &str)]) -> Self {
        let mut engine = Engine::new();
        let requests = Rc::new(RefCell::new(Vec::new()));
        let mut hooks = HostHooks::empty();
        let queue = Rc::clone(&requests);
        hooks.load_imported_module = Some(Rc::new(move |ec, referrer, request, payload| {
            let base = match &referrer {
                ModuleReferrer::Module(module) => ec.module_url(module),
                ModuleReferrer::Realm(_) => None,
            };
            let base = base.unwrap_or_else(|| String::from("app/page.html"));
            let url = resolve(&base, &ec.js_string_to_rust_string(&request.specifier));
            queue.borrow_mut().push(Request {
                url,
                referrer,
                request,
                payload,
            });
        }));
        JsEngine::set_host_hooks(&mut engine, hooks);
        let sources = sources
            .iter()
            .map(|(url, source)| (String::from(*url), String::from(*source)))
            .collect();
        Self {
            engine,
            sources,
            modules: HashMap::new(),
            requests,
        }
    }

    fn module(&mut self, url: &str) -> Completion<Module, Types> {
        if let Some(module) = self.modules.get(url) {
            return Ok(module.clone());
        }
        let Some(source) = self.sources.get(url) else {
            return Err(self.engine.new_type_error(&format!("no source for {url}")));
        };
        let realm = self.engine.current_realm();
        let module = self.engine.parse_module(source, Some(url), &realm)?;
        self.modules.insert(String::from(url), module.clone());
        Ok(module)
    }

    fn checkpoint(&mut self) {
        self.engine
            .perform_a_microtask_checkpoint()
            .expect("the microtasks run");
    }

    fn pending(&self) -> Vec<String> {
        let requests = self.requests.borrow();
        requests.iter().map(|request| request.url.clone()).collect()
    }

    fn finish(&mut self, url: &str) {
        let index = self.pending().iter().position(|pending| pending == url);
        let request = self
            .requests
            .borrow_mut()
            .remove(index.expect("the module was requested"));
        let result = self.module(url);
        finish_loading_imported_module(
            &mut self.engine,
            &request.referrer,
            &request.request,
            request.payload,
            result,
        )
        .expect("the load continues");
        self.checkpoint();
    }

    fn finish_all(&mut self) {
        while let Some(url) = self.pending().first().cloned() {
            self.finish(&url);
        }
    }

    fn load(&mut self, url: &str) -> (Module, <Types as JsTypes>::Promise) {
        let module = self.module(url).unwrap_or_else(|_| panic!("{url} parses"));
        let promise = load_requested_modules(&mut self.engine, &module);
        (module, promise.unwrap_or_else(|_| panic!("{url} loads")))
    }

    fn state(&mut self, promise: &<Types as JsTypes>::Promise) -> Result<Option<()>, String> {
        let promise = Types::object_from_promise(promise.clone());
        match self.engine.promise_state(&promise) {
            Ok(PromiseState::Pending) => Ok(None),
            Ok(PromiseState::Fulfilled(_)) => Ok(Some(())),
            Ok(PromiseState::Rejected(reason)) => Err(self.string(reason)),
            Err(error) => Err(self.string(error)),
        }
    }

    /// Loads, links and evaluates `url`, completing requests in order.
    fn import(&mut self, url: &str) -> Result<(), String> {
        let (module, promise) = self.load(url);
        self.finish_all();
        self.state(&promise)?.expect("the graph is loaded");
        if let Err(error) = self.engine.link_module(&module) {
            return Err(self.string(error));
        }
        let promise = match self.engine.evaluate_module(&module) {
            Ok(promise) => promise,
            Err(error) => return Err(self.string(error)),
        };
        self.checkpoint();
        self.finish_all();
        self.state(&promise).map(|_| ())
    }

    fn string(&mut self, value: Value) -> String {
        self.engine
            .to_rust_string(value)
            .unwrap_or_else(|_| panic!("the value converts to a string"))
    }

    fn run(&mut self, source: &str) {
        if let Err(error) = ExecutionContext::evaluate_script(&mut self.engine, source) {
            panic!("script failed: {}", self.string(error));
        }
        self.checkpoint();
    }

    fn eval(&mut self, source: &str) -> String {
        match ExecutionContext::evaluate_script(&mut self.engine, source) {
            Ok(value) | Err(value) => self.string(value),
        }
    }
}

#[test]
fn static_imports_complete_in_any_order() {
    let mut host = Host::new(&[
        (
            "app/main.js",
            "import { a } from './a.js'; import { b } from './b.js'; globalThis.result = a + b;",
        ),
        ("app/a.js", "export const a = 'a';"),
        ("app/b.js", "export { c as b } from './c.js';"),
        ("app/c.js", "export const c = 'c';"),
    ]);
    let (module, promise) = host.load("app/main.js");
    assert_eq!(host.pending(), ["app/a.js", "app/b.js"]);
    host.finish("app/b.js");
    assert_eq!(host.pending(), ["app/a.js", "app/c.js"]);
    host.finish("app/a.js");
    assert_eq!(host.state(&promise), Ok(None));
    host.finish("app/c.js");
    assert_eq!(host.state(&promise), Ok(Some(())));
    assert!(host.engine.link_module(&module).is_ok());
    assert!(host.engine.evaluate_module(&module).is_ok());
    assert_eq!(host.eval("result"), "ac");
}

#[test]
fn specifiers_resolve_against_the_importing_module() {
    let mut host = Host::new(&[
        ("app/main.js", "import './lib/deep/one.js';"),
        (
            "app/lib/deep/one.js",
            "import { two } from '../two.js'; globalThis.result = two;
             import('./three.js').then(ns => { result += ns.default; });",
        ),
        ("app/lib/two.js", "export const two = 'two';"),
        ("app/lib/deep/three.js", "export default 'three';"),
    ]);
    assert_eq!(host.import("app/main.js"), Ok(()));
    assert_eq!(host.eval("result"), "twothree");
}

#[test]
fn shared_and_cyclic_imports_evaluate_once() {
    let mut host = Host::new(&[
        ("app/main.js", "import './a.js'; import './b.js';"),
        (
            "app/a.js",
            "import { b } from './b.js'; globalThis.log = (globalThis.log ?? '') + 'a';
             export const a = () => b;",
        ),
        (
            "app/b.js",
            "import { a } from './a.js'; globalThis.log = (globalThis.log ?? '') + 'b';
             export const b = 1; globalThis.check = () => a();",
        ),
    ]);
    assert_eq!(host.import("app/main.js"), Ok(()));
    assert_eq!(host.eval("log"), "ba");
    assert_eq!(host.eval("check()"), "1");
}

#[test]
fn a_script_can_import_while_other_jobs_run() {
    let mut host = Host::new(&[
        (
            "app/a.js",
            "import { b } from './b.js'; export const a = 'a' + b;",
        ),
        ("app/b.js", "export const b = 'b';"),
    ]);
    host.run(
        "globalThis.log = [];
         import('./a.js').then(ns => { globalThis.first = ns; log.push(ns.a); });
         import('./a.js').then(ns => log.push(ns === first));
         Promise.resolve().then(() => log.push('job'));",
    );
    assert_eq!(host.pending(), ["app/a.js", "app/a.js"]);
    assert_eq!(host.eval("log.join()"), "job");
    host.finish("app/a.js");
    assert_eq!(host.eval("log.join()"), "job");
    host.finish_all();
    assert_eq!(host.eval("log.join()"), "job,ab,true");
    host.run("import('./a.js').then(ns => log.push(ns === first));");
    host.finish_all();
    assert_eq!(host.eval("log.join()"), "job,ab,true,true");
}

#[test]
fn a_dynamic_import_returns_the_statically_imported_module() {
    let mut host = Host::new(&[
        (
            "app/main.js",
            "import * as dep from './dep.js';
             import('./dep.js').then(ns => { globalThis.same = ns === dep; });",
        ),
        ("app/dep.js", "export const dep = 1;"),
    ]);
    assert_eq!(host.import("app/main.js"), Ok(()));
    assert_eq!(host.eval("same"), "true");
}

#[test]
fn a_dynamic_import_waits_for_top_level_await() {
    let mut host = Host::new(&[
        (
            "app/slow.js",
            "export const dep = (await import('./dep.js')).dep;",
        ),
        ("app/dep.js", "export const dep = 'dep';"),
    ]);
    host.run("import('./slow.js').then(ns => { globalThis.result = ns.dep; });");
    host.finish("app/slow.js");
    assert_eq!(host.eval("typeof result"), "undefined");
    host.finish("app/dep.js");
    assert_eq!(host.eval("result"), "dep");
}

#[test]
fn a_failed_static_import_can_be_retried() {
    let mut host = Host::new(&[
        (
            "app/main.js",
            "import { a } from './a.js'; globalThis.result = a;",
        ),
        ("app/a.js", "export { a } from './b.js';"),
    ]);
    assert_eq!(
        host.import("app/main.js"),
        Err(String::from("TypeError: no source for app/b.js"))
    );
    host.sources.insert(
        String::from("app/b.js"),
        String::from("export const a = 'retried';"),
    );
    assert_eq!(host.import("app/main.js"), Ok(()));
    assert_eq!(host.eval("result"), "retried");
}

#[test]
fn static_import_errors_reach_the_host() {
    let mut host = Host::new(&[
        ("app/syntax.js", "import './broken.js';"),
        ("app/broken.js", "export const = 1;"),
        ("app/missing.js", "import { nothing } from './dep.js';"),
        ("app/dep.js", "export const dep = 1;"),
        ("app/throws.js", "import './thrower.js';"),
        ("app/thrower.js", "throw new RangeError('thrown');"),
        (
            "app/attribute.js",
            "import './dep.js' with { unknown: 'x' };",
        ),
    ]);
    let mut error = |url: &str| host.import(url).expect_err("the import fails");
    assert!(error("app/syntax.js").starts_with("SyntaxError"));
    assert!(error("app/missing.js").starts_with("SyntaxError"));
    assert_eq!(error("app/throws.js"), "RangeError: thrown");
    assert!(error("app/attribute.js").starts_with("SyntaxError"));
}

#[test]
fn dynamic_import_errors_reject_the_promise() {
    let mut host = Host::new(&[
        ("app/thrower.js", "throw new RangeError('thrown');"),
        ("app/broken.js", "export const = 1;"),
        ("app/missing.js", "import { nothing } from './dep.js';"),
        ("app/dep.js", "export const dep = 1;"),
    ]);
    host.run(
        "globalThis.errors = {};
         for (const name of ['absent', 'thrower', 'broken', 'missing'])
           import(`./${name}.js`).catch(error => { errors[name] = String(error); });
         import('./dep.js', { with: { unknown: 'x' } })
           .catch(error => { errors.attribute = error.name; });",
    );
    host.finish_all();
    assert_eq!(
        host.eval("errors.absent"),
        "TypeError: no source for app/absent.js"
    );
    assert_eq!(host.eval("errors.thrower"), "RangeError: thrown");
    assert!(host.eval("errors.broken").starts_with("SyntaxError"));
    assert!(host.eval("errors.missing").starts_with("SyntaxError"));
    assert_eq!(host.eval("errors.attribute"), "TypeError");
}

#[test]
fn the_type_attribute_reaches_the_host() {
    let mut host = Host::new(&[(
        "app/main.js",
        "import './data.json' with { type: 'json' }; ",
    )]);
    host.load("app/main.js");
    host.run("import('./data.json', { with: { type: 'json' } });");
    let requests = host.requests.take();
    assert_eq!(requests.len(), 2);
    for request in requests {
        let [(_, value)] = &request.request.attributes[..] else {
            panic!("the request has one attribute");
        };
        assert_eq!(host.string(value.clone()), "json");
    }
}

#[test]
fn imports_fail_without_a_hook() {
    let mut host = Host::new(&[("app/main.js", "import './a.js';")]);
    JsEngine::set_host_hooks(&mut host.engine, HostHooks::empty());
    assert_eq!(
        host.import("app/main.js"),
        Err(String::from("TypeError: the host does not load modules"))
    );
    host.run("import('./a.js').catch(error => { globalThis.error = error.name; });");
    assert_eq!(host.eval("error"), "TypeError");
}
