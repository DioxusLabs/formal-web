# QuickJS backend

The backend calls the C API of quickjs-ng through `rquickjs-sys`.

## Lifetime model

- **Handles.** `QjsValue`, `QjsObject`, and the other value types own one
  QuickJS reference each. A handle on the Rust stack is a root. The same handle
  inside traced storage is an edge once `Trace` reports it, so `store_traced`
  and `make_strong_traced` do nothing here.
- **Report each owned reference at most once.** The cycle collector subtracts
  reported references from reference counts. A double report frees a live
  object; a missing report only keeps an object alive.
- **Cells.** A `GcCell` is its own QuickJS object, so clones of a cell report
  the cell and the cell reports its contents.
- **`Rc`.** A shared `Rc` is reached once per owner but owns its contents once,
  so `Trace for Rc<T>` reports contents only while it has one owner. Put shared
  script references in a `GcCell`.
- **Borrows.** Contents under a mutable borrow go unreported for that
  collection.
- **Reflectors** are weak. The finalizer of a platform object clears them.
- **Realms.** Dropping the owning `QjsEngine` closes its realm: host data and
  the global object's platform data are released. Functions of the realm still
  run. The runtime is freed when no realm and no handle is left.

## `prelude.js`

Operations missing from the C API are JavaScript functions over primordials,
evaluated before any other script in the realm.

## Checking memory safety

`rquickjs-sys` defines `NDEBUG`, which removes QuickJS's reference-count
assertions. Build with `CFLAGS=-UNDEBUG` when changing tracing or ownership.

## Gaps

- `generator_start` is a `todo!()`, and host hooks are ignored.
- `store_host_any_traced` data roots its values until the realm is closed.
- A promise reaction queued by QuickJS refers to its context without owning it.
  The contexts of closed realms are kept until the queue drains. A closed realm
  whose functions later queue a reaction is not covered.
- A realm made by `JsEngine::create_realm` is never closed.
- Promise jobs still queued when the last realm closes leak the runtime if they
  reach platform objects.
- `get_function_realm` returns the current realm for script functions.
- Running scripts cannot be interrupted.
- Module imports are not loaded.
- There is no `Intl` and no WebAssembly.
