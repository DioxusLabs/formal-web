// Operations the QuickJS C API does not expose, as functions over primordials
// captured before any other script runs in the realm.
(() => {
  "use strict";
  const { apply, construct, getPrototypeOf, setPrototypeOf, ownKeys, set } = Reflect;
  const { freeze, seal, isFrozen, isSealed, getOwnPropertyDescriptor } = Object;
  const { isArray } = Array;
  const parseBigInt = BigInt;
  const Errors = [Error, TypeError, RangeError, SyntaxError];
  const PrimordialError = TypeError;
  const PrimordialPromise = Promise;
  const PrimordialProxy = Proxy;
  const PrimordialRegExp = RegExp;
  const PrimordialWeakRef = WeakRef;
  const PrimordialDataView = DataView;
  const wellKnown = { __proto__: null };
  for (const name of ownKeys(Symbol)) {
    if (typeof Symbol[name] === "symbol") wellKnown[name] = Symbol[name];
  }
  const { iterator, toPrimitive, species } = wellKnown;

  const method = (owner, name) => {
    const fn = owner[name];
    return (receiver, ...args) => apply(fn, receiver, args);
  };
  const getter = (owner, name) => {
    const fn = getOwnPropertyDescriptor(owner, name).get;
    return receiver => apply(fn, receiver, []);
  };

  const TypedArrayPrototype = getPrototypeOf(Uint8Array.prototype);
  // Indexed by `JSTypedArrayEnum`.
  const typedArrays = [
    Uint8ClampedArray, Int8Array, Uint8Array, Int16Array, Uint16Array, Int32Array, Uint32Array,
    BigInt64Array, BigUint64Array, Float16Array, Float32Array, Float64Array,
  ];
  const typedArrayBuffer = getter(TypedArrayPrototype, "buffer");
  const typedArrayOffset = getter(TypedArrayPrototype, "byteOffset");
  const typedArrayLength = getter(TypedArrayPrototype, "byteLength");
  const dataViewBuffer = getter(DataView.prototype, "buffer");
  const dataViewOffset = getter(DataView.prototype, "byteOffset");
  const dataViewLength = getter(DataView.prototype, "byteLength");
  const resizable = getter(ArrayBuffer.prototype, "resizable");
  const getTime = method(Date.prototype, "getTime");
  const exec = method(RegExp.prototype, "exec");
  const source = getter(RegExp.prototype, "source");
  const flags = getter(RegExp.prototype, "flags");
  const mapForEach = method(Map.prototype, "forEach");
  const mapSet = method(Map.prototype, "set");
  const setForEach = method(Set.prototype, "forEach");
  const setAdd = method(Set.prototype, "add");
  const deref = method(WeakRef.prototype, "deref");
  const then = method(Promise.prototype, "then");
  const promiseResolve = method(Promise, "resolve");
  const unwrap = [
    method(Number.prototype, "valueOf"),
    method(String.prototype, "valueOf"),
    method(Boolean.prototype, "valueOf"),
    method(BigInt.prototype, "valueOf"),
  ];

  const isObject = value => (typeof value === "object" && value !== null) || typeof value === "function";
  const fail = message => { throw new PrimordialError(message); };
  const methodOf = (value, key) => {
    const fn = value[key];
    if (fn === undefined || fn === null) return undefined;
    return typeof fn === "function" ? fn : fail("property is not a function");
  };
  const primitive = (input, hint) => {
    if (!isObject(input)) return input;
    const exotic = methodOf(input, toPrimitive);
    if (exotic !== undefined) {
      const result = apply(exotic, input, [hint]);
      return isObject(result) ? fail("cannot convert object to primitive value") : result;
    }
    const names = hint === "string" ? ["toString", "valueOf"] : ["valueOf", "toString"];
    for (let index = 0; index < 2; index++) {
      const fn = input[names[index]];
      if (typeof fn === "function") {
        const result = apply(fn, input, []);
        if (!isObject(result)) return result;
      }
    }
    return fail("cannot convert object to primitive value");
  };
  const settle = (done, value, close, resolve, reject) => {
    let wrapper;
    try {
      wrapper = promiseResolve(PrimordialPromise, value);
    } catch (error) {
      if (!done && close !== undefined) close();
      reject(error);
      return;
    }
    then(
      wrapper,
      result => resolve({ value: result, done }),
      error => {
        if (!done && close !== undefined) close();
        reject(error);
      },
    );
  };

  const iteratorPrototype = getPrototypeOf(getPrototypeOf([][iterator]()));
  const asyncIteratorPrototype = getPrototypeOf(
    getPrototypeOf(getPrototypeOf((async function* () {})())),
  );
  const intrinsics = [
    ArrayBuffer, SharedArrayBuffer, Promise, Object, Function, Error, TypeError, RangeError,
    SyntaxError, ReferenceError, URIError, EvalError, Array, Uint8Array, Boolean, Number, String,
    BigInt, Date, RegExp, Map, Set,
    Boolean.prototype, Number.prototype, String.prototype, BigInt.prototype, Date.prototype,
    RegExp.prototype, Map.prototype, Set.prototype, Error.prototype, TypeError.prototype,
    RangeError.prototype, SyntaxError.prototype, ReferenceError.prototype, URIError.prototype,
    EvalError.prototype, Object.prototype, Function.prototype,
    asyncIteratorPrototype, iteratorPrototype,
  ];

  return {
    __proto__: null,
    toPrimitive: primitive,
    toBigInt(value) {
      const result = primitive(value, "number");
      return typeof result === "number" ? fail("cannot convert number to bigint") : parseBigInt(result);
    },
    stringToBigInt(text) {
      try { return parseBigInt(text); } catch { return undefined; }
    },
    isArray,
    reflectSet: set,
    setPrototypeOf,
    setIntegrity(object, frozen) {
      try {
        (frozen ? freeze : seal)(object);
        return true;
      } catch (error) {
        if (error instanceof PrimordialError) return false;
        throw error;
      }
    },
    testIntegrity: (object, frozen) => (frozen ? isFrozen : isSealed)(object),
    speciesConstructor(object, fallback) {
      const constructor = object.constructor;
      if (constructor === undefined) return fallback;
      if (!isObject(constructor)) fail("constructor is not an object");
      const result = constructor[species];
      return result === undefined || result === null ? fallback : result;
    },
    asyncFromSync(syncIterator, next) {
      const close = () => {
        try {
          const fn = methodOf(syncIterator, "return");
          if (fn !== undefined) apply(fn, syncIterator, []);
        } catch {}
      };
      const step = (run, closes) => new PrimordialPromise((resolve, reject) => {
        const result = run(resolve);
        if (result === undefined) return;
        if (!isObject(result)) fail("iterator result is not an object");
        settle(!!result.done, result.value, closes ? close : undefined, resolve, reject);
      });
      return {
        __proto__: asyncIteratorPrototype,
        next: (...args) => step(() => apply(next, syncIterator, args), true),
        return: (...args) => step(resolve => {
          const fn = methodOf(syncIterator, "return");
          if (fn !== undefined) return apply(fn, syncIterator, args);
          resolve({ value: args[0], done: true });
          return undefined;
        }, false),
        throw: (...args) => step(() => {
          const fn = methodOf(syncIterator, "throw");
          if (fn !== undefined) return apply(fn, syncIterator, args);
          close();
          return fail("iterator has no throw method");
        }, true),
      };
    },
    isResizable: resizable,
    typedArrayBuffer,
    typedArrayOffset,
    typedArrayLength,
    newTypedArray: (kind, buffer, offset, length) =>
      length === undefined
        ? new typedArrays[kind](buffer, offset)
        : new typedArrays[kind](buffer, offset, length),
    dataViewBuffer,
    dataViewOffset,
    dataViewLength,
    newDataView: (buffer, offset, length) => new PrimordialDataView(buffer, offset, length),
    dateValue: getTime,
    regExpSource: source,
    regExpFlags: flags,
    regExpCreate: (pattern, flags) => new PrimordialRegExp(pattern, flags),
    regExpExec: exec,
    mapEntries(map) {
      const entries = [];
      let length = 0;
      mapForEach(map, (value, key) => {
        entries[length++] = key;
        entries[length++] = value;
      });
      return entries;
    },
    mapSet,
    setValues(target) {
      const values = [];
      let length = 0;
      setForEach(target, value => { values[length++] = value; });
      return values;
    },
    setAdd,
    promiseResolve,
    promiseCapability(constructor) {
      let resolve, reject;
      const promise = new constructor((resolveFn, rejectFn) => {
        if (resolve !== undefined || reject !== undefined) fail("promise executor called twice");
        resolve = resolveFn;
        reject = rejectFn;
      });
      if (typeof resolve !== "function" || typeof reject !== "function") {
        fail("promise resolving functions are not callable");
      }
      return [promise, resolve, reject];
    },
    wellKnownSymbol: name => wellKnown[name],
    newError: (kind, message) => new Errors[kind](message),
    describeError: error => `${error.name}: ${error.message}`,
    createProxy: (target, handler) => new PrimordialProxy(target, handler),
    createWeakRef: object => new PrimordialWeakRef(object),
    derefWeakRef: deref,
    unwrapPrimitive(object) {
      for (let index = 0; index < unwrap.length; index++) {
        try { return unwrap[index](object); } catch {}
      }
      return undefined;
    },
    intrinsics: () => intrinsics,
    nativeClassSamples: () => [
      new Boolean(false), new Number(0), new String(""), Object(parseBigInt(0)),
      new SharedArrayBuffer(0), (function* () {})(), (async function* () {})(),
    ],
  };
})()
