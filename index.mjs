import assert from 'node:assert/strict';

const PENDING = 'pending';
const FULFILLED = 'fulfilled';
const REJECTED = 'rejected';

function resolvePromise(promise2, x, resolve, reject) {
  if (promise2 === x) {
    return reject(new TypeError('Ciclo de encadenamiento detectado en MiPromesa'));
  }

  if (x instanceof MiPromesa) {
    return x.then(
      (y) => resolvePromise(promise2, y, resolve, reject),
      reject
    );
  }

  if (x !== null && (typeof x === 'object' || typeof x === 'function')) {
    let called = false;
    try {
      const then = x.then;
      if (typeof then === 'function') {
        then.call(
          x,
          (y) => {
            if (called) return;
            called = true;
            resolvePromise(promise2, y, resolve, reject);
          },
          (r) => {
            if (called) return;
            called = true;
            reject(r);
          }
        );
      } else {
        resolve(x);
      }
    } catch (err) {
      if (!called) {
        called = true;
        reject(err);
      }
    }
  } else {
    resolve(x);
  }
}

export class MiPromesa {
  #state = PENDING;
  #value = undefined;
  #handlers = [];

  constructor(executor) {
    if (typeof executor !== 'function') {
      throw new TypeError('El executor de MiPromesa debe ser una función');
    }

    const resolve = (value) => {
      resolvePromise(
        this,
        value,
        (val) => this.#settle(FULFILLED, val),
        (reason) => this.#settle(REJECTED, reason)
      );
    };

    const reject = (reason) => {
      this.#settle(REJECTED, reason);
    };

    try {
      executor(resolve, reject);
    } catch (err) {
      reject(err);
    }
  }

  #settle(state, value) {
    if (this.#state !== PENDING) return;
    this.#state = state;
    this.#value = value;
    this.#flushHandlers();
  }

  #flushHandlers() {
    if (this.#state === PENDING) return;
    queueMicrotask(() => {
      while (this.#handlers.length > 0) {
        const handler = this.#handlers.shift();
        this.#runHandler(handler);
      }
    });
  }

  #runHandler({ onFulfilled, onRejected, resolve, reject, promise2 }) {
    try {
      if (this.#state === FULFILLED) {
        if (typeof onFulfilled === 'function') {
          const x = onFulfilled(this.#value);
          resolvePromise(promise2, x, resolve, reject);
        } else {
          resolve(this.#value);
        }
      } else {
        if (typeof onRejected === 'function') {
          const x = onRejected(this.#value);
          resolvePromise(promise2, x, resolve, reject);
        } else {
          reject(this.#value);
        }
      }
    } catch (err) {
      reject(err);
    }
  }

  then(onFulfilled, onRejected) {
    let resolve2;
    let reject2;
    const promise2 = new MiPromesa((res, rej) => {
      resolve2 = res;
      reject2 = rej;
    });

    this.#handlers.push({
      onFulfilled,
      onRejected,
      resolve: resolve2,
      reject: reject2,
      promise2,
    });

    if (this.#state !== PENDING) {
      this.#flushHandlers();
    }

    return promise2;
  }

  catch(onRejected) {
    return this.then(undefined, onRejected);
  }

  finally(onFinally) {
    if (typeof onFinally !== 'function') {
      return this.then(onFinally, onFinally);
    }
    return this.then(
      (value) => MiPromesa.resolve(onFinally()).then(() => value),
      (reason) => MiPromesa.resolve(onFinally()).then(() => { throw reason; })
    );
  }

  static resolve(value) {
    if (value instanceof MiPromesa) return value;
    return new MiPromesa((resolve) => resolve(value));
  }

  static reject(reason) {
    return new MiPromesa((_, reject) => reject(reason));
  }

  static all(iterable) {
    return new MiPromesa((resolve, reject) => {
      const items = Array.from(iterable);
      if (items.length === 0) return resolve([]);

      const results = new Array(items.length);
      let completed = 0;

      items.forEach((item, index) => {
        MiPromesa.resolve(item).then(
          (val) => {
            results[index] = val;
            completed++;
            if (completed === items.length) {
              resolve(results);
            }
          },
          reject
        );
      });
    });
  }

  static race(iterable) {
    return new MiPromesa((resolve, reject) => {
      for (const item of iterable) {
        MiPromesa.resolve(item).then(resolve, reject);
      }
    });
  }

  static allSettled(iterable) {
    return new MiPromesa((resolve) => {
      const items = Array.from(iterable);
      if (items.length === 0) return resolve([]);

      const results = new Array(items.length);
      let remaining = items.length;

      items.forEach((item, index) => {
        MiPromesa.resolve(item).then(
          (value) => {
            results[index] = { status: 'fulfilled', value };
            if (--remaining === 0) resolve(results);
          },
          (reason) => {
            results[index] = { status: 'rejected', reason };
            if (--remaining === 0) resolve(results);
          }
        );
      });
    });
  }
}

async function runTests() {
  // 1. Orden de microtareas (asincronía estricta)
  const orden = [];
  orden.push('sync-1');
  const pMicro = new MiPromesa((resolve) => {
    orden.push('executor');
    resolve('ok');
  }).then((v) => {
    orden.push(`then-${v}`);
    return v;
  });
  orden.push('sync-2');
  await pMicro;
  assert.deepEqual(orden, ['sync-1', 'executor', 'sync-2', 'then-ok']);

  // 2. Encadenamiento, valores thenable y propagación de errores
  const res = await MiPromesa.resolve(2)
    .then((n) => n * 3)
    .then((n) => ({ then: (ok) => ok(n + 4) }))
    .then(() => {
      throw new Error('fallo controlado');
    })
    .catch((err) => `recuperado:${err.message}`)
    .finally(() => 'valor-ignorado');
  assert.equal(res, 'recuperado:fallo controlado');

  // 3. finally preserva rechazo original
  let rechazoPreservado = null;
  let finallyEjecutado = false;
  await MiPromesa.reject(new Error('boom'))
    .finally(() => {
      finallyEjecutado = true;
    })
    .catch((err) => {
      rechazoPreservado = err.message;
    });
  assert.equal(finallyEjecutado, true);
  assert.equal(rechazoPreservado, 'boom');

  // 4. Detección de ciclo
  const pCiclo = MiPromesa.resolve(1).then(() => pCiclo);
  await assert.rejects(
    () => pCiclo,
    (err) => err instanceof TypeError && /Ciclo/.test(err.message)
  );

  // 5. all, race, allSettled
  const allRes = await MiPromesa.all([
    new MiPromesa((r) => setTimeout(() => r('A'), 15)),
    'B',
    MiPromesa.resolve('C'),
  ]);
  assert.deepEqual(allRes, ['A', 'B', 'C']);
  assert.deepEqual(await MiPromesa.all([]), []);

  const raceRes = await MiPromesa.race([
    new MiPromesa((r) => setTimeout(() => r('lento'), 30)),
    new MiPromesa((r) => setTimeout(() => r('rapido'), 5)),
  ]);
  assert.equal(raceRes, 'rapido');

  const settled = await MiPromesa.allSettled([
    MiPromesa.resolve(42),
    MiPromesa.reject('err-1'),
  ]);
  assert.deepEqual(settled, [
    { status: 'fulfilled', value: 42 },
    { status: 'rejected', reason: 'err-1' },
  ]);

  console.log('✔ [02_promesas_desde_cero] Todas las pruebas pasaron correctamente.');
}

if (import.meta.url === `file://${process.argv[1]}`) {
  runTests();
}
