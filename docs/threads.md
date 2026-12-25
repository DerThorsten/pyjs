# Threads (experimental)

pyjs can be built with threads: `threading.Thread`, `concurrent.futures`,
`asyncio.to_thread`, ... then work in the browser. It is a build of its own
(emscripten pthreads, a Python built with threads), next to the default build
without threads, and it is not published as npm package yet.

Every Python thread but the main one runs in a **web worker of its own**. The
Python objects are shared between the threads (one WebAssembly memory, one
GIL); the JavaScript objects are not: each thread has its own.

## Building and testing

The same pixi tasks as for the default build ([development](development.md)),
in the environment `threads`:

```bash
pixi run -e threads build wasm32
pixi run -e threads test wasm32                              # build + the test suite
pixi run -e threads test wasm32 chromium "main worker" no-jspi
pixi run -e threads run-tests wasm32 chromium main jspi test_threads   # only the thread tests
```

It builds against the emscripten-forge channel `7x-experimental` (emscripten
7.0.5, packages built with pthreads: `emscripten-abi 7.0.5 pthreads_*`),
with environments of its own (`threads`, `host-<wasm>-threads`,
`npm-env-<wasm>-threads`) and writes to `build_root-threads/`. For cmake it
is the option `-DPYJS_THREADS=ON` (set as well when the compiler flags have
`-pthread`, as with the compiler package `emscripten-mt_emscripten-wasm32`).
The whole test suite runs on this build; the thread tests are
`tests/test_threads.py` (skipped in the default build).

## What a page needs

- **Cross-origin isolation.** Threads share memory (`SharedArrayBuffer`),
  which browsers only allow on a cross-origin isolated page. The server must
  send these headers with the page (and the worker scripts):

  ```
  Cross-Origin-Opener-Policy: same-origin
  Cross-Origin-Embedder-Policy: require-corp
  ```

  (`credentialless` instead of `require-corp` also works where the browser
  has it.) `globalThis.crossOriginIsolated` is then `true`. Everything the
  page loads from other origins must allow it (CORS or a
  `Cross-Origin-Resource-Policy` header).
- **The classic runtime script.** The worker of a thread loads
  `pyjs_runtime_browser.js` (a classic script); the npm package of a build
  with threads ships it next to `pyjs_runtime_browser.mjs` and passes its
  url (`mainScriptUrlOrBlob`). An embedder that loads the runtime as ES
  module itself must set `mainScriptUrlOrBlob` on the Module too.

## The worker pool

The web workers are created when the runtime starts, **4 by default**: a
thread cannot be started in a worker that is created only then (the starting
thread would have to go back to its event loop first). So the size of the
pool is the number of Python threads that can run at the same time. One more
raises `RuntimeError: can't start new thread`; when a thread has ended, its
worker runs the next one.

The size is the Module option `pthreadPoolSize`:

```js
const pyjs = await initializePyjsRuntime({ moduleOptions: { pthreadPoolSize: 8 } });
```

(cmake: `PYJS_PTHREAD_POOL_SIZE`, emscripten's `-sPTHREAD_POOL_SIZE`). Every
worker loads the runtime script and costs memory and start-up time, whether a
thread uses it or not.

**The number of cores** Python sees (`os.cpu_count()`, and with it the thread
pools of libraries that start one thread per core) is half of the pool: 2
with the default pool, never more than the machine has, at least 1. The
Module option `numLogicalCores` sets another number. (This needs the
emscripten of the emscripten-forge channel with its patch 0018; an older one
reports the cores of the machine, which is more than the pool can run.)

## What works in a thread

- **JavaScript**, with the objects of the thread's own worker: `pyjs.js`
  (`globalThis`) is the global object of that worker (a
  `DedicatedWorkerGlobalScope`: no `document`, no DOM), `js.Object.new()`,
  `pyjs.to_js` / `to_py`, `pyjs.create_proxy`, callbacks from JavaScript into
  Python (they run in that thread).
- **A JSProxy only works in the thread that made it.** Used in another
  thread, it raises `RuntimeError: this JavaScript object belongs to another
  thread ...` (its `repr` does not raise). Pass Python values between
  threads, not JavaScript objects. `pyjs.js` and the emscripten Module are
  the exception: they work everywhere and mean the objects of the calling
  thread. A `JSException` raised in one thread and caught in another keeps
  `name`, `message`, `stack` and `str()`; its `js_error` stayed in its
  thread.
- **Promises, with JSPI** (`pyjs.jspi_enabled()`): `pyjs.run_sync(promise)`
  suspends the thread, and the event loop of its worker runs meanwhile
  (timers, `fetch`, callbacks into Python). `asyncio.run(...)` in a thread is
  a normal blocking event loop that can `await` JavaScript promises.
  **Without JSPI** a thread blocks its worker while it runs, so a promise
  could never settle: `run_sync` and `await promise` raise `RuntimeError`;
  everything else works (also `asyncio.run` with timers and futures).
- `threading` (`Lock`, `Event`, `Barrier`, ...), `queue`,
  `concurrent.futures.ThreadPoolExecutor`, `asyncio.to_thread` /
  `loop.run_in_executor` from the main thread's loop, and
  `loop.call_soon_threadsafe` in both directions.
- `time.sleep` in a thread really blocks (that thread only).
- The GIL is released while a thread is in its browser event loop or
  suspended in `run_sync`, also the main thread: threads run while the page
  is idle or waits for a promise.

## Limits

- **A thread starting a thread** needs the main thread in its event loop
  (the main thread owns the workers): it does not work while the main thread
  blocks, e.g. in `join()` of the starting thread.
- **Give `ThreadPoolExecutor` a `max_workers`** that fits into the pool (its
  default is larger than 4 on most machines), and shut it down: its idle
  threads keep their workers. The executor of the main event loop
  (`asyncio.to_thread`, `run_in_executor(None, ...)`) uses half of the pool
  at most; `await loop.shutdown_default_executor()` gives its workers back.
- **A blocked main thread blocks some browser APIs of the workers.** When
  the runtime runs in the page's main thread and that waits for a thread
  (`join()`, a lock: it spins, a page cannot sleep), things a worker asks
  the page for do not arrive. Seen with `navigator.gpu.requestAdapter()` in
  Chromium. Wait in the event loop instead (`await asyncio.to_thread(...)`).
- The JavaScript side of a worker is reset when its thread ends (handles,
  queued callbacks, suspended calls), but its `globalThis` is not: what a
  thread stores there is seen by a later thread on that worker. A timer a
  thread leaves behind fires in that worker: its Python callback throws there
  if no thread runs, and runs in the later thread otherwise.
- Shared libraries of packages (`.so`) are loaded in every worker;
  emscripten calls dynamic linking with threads experimental.
- Only Chromium is tested (wasm32 and wasm64); Firefox, WebKit and other
  embedders than the npm package are not.
