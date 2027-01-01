//! Lifetime tests: each one fails if a reference is leaked or reported twice.

use std::cell::Cell;
use std::rc::Rc;

use crate::gc::{Finalize, GcCell, JsTypesGcExt, Trace, create_platform_object, gc_cell_new};
use crate::{EcmascriptHost, ExecutionContext, JsTypes, associate_existing_object};

use super::runtime::LIVE_RUNTIMES;
use super::{QjsEngine, QjsObject, QjsTypes, Tracer, create_builtin_fn_with_captures};

/// Platform data that refers back to script and counts its drops.
struct Node {
    link: GcCell<Option<QjsObject>>,
    drops: Rc<Cell<u32>>,
}

impl Drop for Node {
    fn drop(&mut self) {
        self.drops.set(self.drops.get() + 1);
    }
}

// SAFETY: visits the one field that owns a reference.
unsafe impl Trace for Node {
    unsafe fn trace(&self, tracer: &mut Tracer) {
        // SAFETY: delegated once.
        unsafe { self.link.trace(tracer) }
    }
}
impl Finalize for Node {}

fn node(engine: &mut QjsEngine, drops: &Rc<Cell<u32>>) -> (QjsObject, GcCell<Option<QjsObject>>) {
    let prototype = engine.create_plain_object(None);
    let link = gc_cell_new(None, engine);
    let data = Node {
        link: link.clone(),
        drops: Rc::clone(drops),
    };
    let ec: &mut dyn ExecutionContext<QjsTypes> = engine;
    (create_platform_object(ec, &prototype, data), link)
}

#[test]
fn dropping_the_engine_frees_the_runtime() {
    drop(QjsEngine::new());
    assert_eq!(LIVE_RUNTIMES.get(), 0);
}

#[test]
fn handles_may_outlive_the_engine() {
    let mut engine = QjsEngine::new();
    let object = engine
        .evaluate_script("({ cycle: {} })")
        .expect("evaluates");
    let key = engine.property_key_from_str("outlives");
    drop(engine);
    assert_eq!(LIVE_RUNTIMES.get(), 1);
    let copy = object.clone();
    drop(object);
    drop(key);
    assert_eq!(LIVE_RUNTIMES.get(), 1);
    drop(copy);
    assert_eq!(LIVE_RUNTIMES.get(), 0);
}

#[test]
fn a_cycle_through_a_cell_is_collected() {
    let drops = Rc::new(Cell::new(0));
    let mut engine = QjsEngine::new();
    let (object, link) = node(&mut engine, &drops);
    link.set(Some(object.clone()), &mut engine);
    drop(link);
    engine.gc();
    assert_eq!(drops.get(), 0, "a handle on the Rust stack is a root");
    drop(object);
    assert_eq!(
        drops.get(),
        0,
        "the cycle outlives its last external handle"
    );
    engine.gc();
    assert_eq!(drops.get(), 1);
}

#[test]
fn clones_of_a_cell_report_its_contents_once() {
    let drops = Rc::new(Cell::new(0));
    let mut engine = QjsEngine::new();
    let (first, link) = node(&mut engine, &drops);
    let prototype = engine.create_plain_object(None);
    let ec: &mut dyn ExecutionContext<QjsTypes> = &mut engine;
    let second = create_platform_object(
        ec,
        &prototype,
        Node {
            link: link.clone(),
            drops: Rc::clone(&drops),
        },
    );
    link.set(Some(first.clone()), &mut engine);
    for _ in 0..3 {
        engine.gc();
    }
    assert_eq!(drops.get(), 0);
    drop((first, second, link));
    engine.gc();
    assert_eq!(drops.get(), 2);
}

#[test]
fn a_function_in_a_cycle_with_its_captures_is_collected() {
    let drops = Rc::new(Cell::new(0));
    let mut engine = QjsEngine::new();
    let (object, link) = node(&mut engine, &drops);
    let name = engine.property_key_from_str("f");
    let ec: &mut dyn ExecutionContext<QjsTypes> = &mut engine;
    let function = create_builtin_fn_with_captures::<QjsTypes, _>(
        ec,
        object,
        |_, this, _, _| Ok(this),
        0,
        name,
        false,
    );
    link.set(Some(function), &mut engine);
    drop(link);
    engine.gc();
    assert_eq!(drops.get(), 1);
}

#[test]
fn a_reflector_does_not_keep_its_object_alive() {
    let drops = Rc::new(Cell::new(0));
    let mut engine = QjsEngine::new();
    let (object, link) = node(&mut engine, &drops);
    drop(link);
    let collected = Rc::new(Cell::new(false));
    let flag = Rc::clone(&collected);
    let reflector = QjsTypes::create_reflector_with_finalizer(
        &mut engine,
        &object,
        Box::new(move || flag.set(true)),
    );
    assert!(QjsTypes::upgrade_reflector(&mut engine, &reflector).as_ref() == Some(&object));
    drop(object);
    assert!(collected.get());
    assert!(QjsTypes::upgrade_reflector(&mut engine, &reflector).is_none());
}

#[test]
fn a_closed_child_realm_is_freed() {
    let drops = Rc::new(Cell::new(0));
    let mut parent = QjsEngine::new();
    let baseline = parent.shared().live_handles();
    for _ in 0..3 {
        let mut child = parent.new_child_realm();
        let global = child.realm_global_object();
        let link = gc_cell_new(Some(global.clone()), &mut child);
        let window = Node {
            link,
            drops: Rc::clone(&drops),
        };
        associate_existing_object(&mut child, &global, window);
        child
            .evaluate_script("globalThis.f = () => f; Promise.resolve(f).then(f);")
            .expect("evaluates");
        assert!(child.with_object_any(&global).is_some());
    }
    parent
        .perform_a_microtask_checkpoint()
        .expect("the checkpoint runs");
    parent.gc();
    assert_eq!(drops.get(), 3);
    assert_eq!(parent.shared().live_handles(), baseline);
    drop(parent);
    assert_eq!(LIVE_RUNTIMES.get(), 0);
}

#[test]
fn a_platform_borrow_outlives_its_realm() {
    let drops = Rc::new(Cell::new(0));
    let parent = QjsEngine::new();
    let mut child = parent.new_child_realm();
    let global = child.realm_global_object();
    let window = Node {
        link: gc_cell_new(None, &mut child),
        drops: Rc::clone(&drops),
    };
    associate_existing_object(&mut child, &global, window);
    let borrow = parent.with_object_any(&global).expect("associated data");
    drop(child);
    assert_eq!(drops.get(), 0);
    assert!(borrow.is::<Node>());
    drop(borrow);
    assert_eq!(drops.get(), 1);
}

#[test]
fn a_parent_can_use_an_object_of_a_closed_realm() {
    let mut parent = QjsEngine::new();
    let mut child = parent.new_child_realm();
    let function = child.evaluate_script("(x => [x, 1])").expect("evaluates");
    drop(child);
    parent.gc();
    let function = QjsTypes::value_as_object(&function).expect("a function");
    let undefined = parent.value_undefined();
    let result = parent
        .call(&function, &undefined, std::slice::from_ref(&undefined))
        .expect("the call completes");
    assert!(parent.is_array(&result).expect("IsArray completes"));
}

#[test]
fn modules_evaluate_to_their_namespace() {
    let mut engine = QjsEngine::new();
    let realm = engine.current_realm();
    let namespace =
        crate::JsEngine::evaluate_module(&mut engine, "export const answer = 42;", &realm)
            .expect("the module evaluates");
    let answer = EcmascriptHost::get(&mut engine, &namespace, "answer").expect("the export reads");
    assert_eq!(QjsTypes::value_as_number(&answer), Some(42.0));
}
