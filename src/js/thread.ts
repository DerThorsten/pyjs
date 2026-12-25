// Threads (only in a runtime built with threads).
//
// Every Python thread but the main one runs in a web worker of its own
// (emscripten's pthreads). Each worker loads the runtime script, and with it
// this bundle: its own handle table, scratch memory, proxies, event queue.
// The Python objects are shared (one wasm memory), the JavaScript objects are
// not. So a thread can use JavaScript like the main thread does, with the
// objects of its own worker; a JSProxy of another thread's object raises
// (src/js_proxy.cpp, "threads").
//
// A worker outlives its thread: emscripten gives it to a later thread. The C
// side says when a thread starts using JavaScript (threadBegin, at its first
// use) and when it ends (threadEnd).
//
// Suspending (run_sync, awaiting a JavaScript promise in the thread's event
// loop): a thread blocks its worker while its Python code runs, so nothing a
// promise needs can happen. With JSPI the thread's code is entered through
// WebAssembly.promising (emscripten's thread start, patched in the
// emscripten-forge package, switched on by Module.pthreadEntryPromising
// below): it can then suspend like a promising call, and the worker's event
// loop runs meanwhile. Without JSPI, or with another emscripten, threads
// cannot wait for promises; everything else works.
import { initScratch, resetHandles } from "./codec";
import { forgetSuspendedTasks } from "./jsops";
import { inThreadWorker, jspi, thread } from "./jspi";
import { hasPythonHelpers, initPyProxy, pyimport, releaseLate, setPythonHelpers } from "./pyproxy";
import { clearScheduledCallbacks } from "./scheduler";
import { enterThreadTask, resetStack } from "./stack_state";

// asks emscripten to start threads through WebAssembly.promising
if (jspi.supported) {
  Module.pthreadEntryPromising = true;
}

/**
 * Called in the main thread when Python starts. Works around a bug of
 * emscripten 7.0.5 (dynamic linking with threads; not needed any more with
 * patch 0017 of the emscripten-forge package, which removes that set):
 *
 * A library the main thread loads (dlopen) is loaded into every running
 * thread, except those in PThread.finishedThreads: threads that have ended
 * and are not joined yet, by address. A thread gets into the set by a message
 * of its worker, which the main thread reads in its event loop. When the main
 * thread has joined the thread before that (Thread.join), the address stays
 * in the set for good, and the next thread at that address (usually the next
 * one on that worker) never gets a library that is loaded while it runs: a
 * call into it traps ("table index is out of bounds").
 *
 * So nobody is left out. A thread that has ended refuses the request at once
 * (its mailbox is closed), nothing waits for it.
 */
export function initThreads(): void {
  if (!inThreadWorker && typeof PThread !== "undefined" && PThread.finishedThreads) {
    PThread.finishedThreads.has = () => false;
  }
}

let workerReady = false;

/** the thread of this worker uses JavaScript for the first time */
export function threadBegin(): void {
  if (!inThreadWorker) {
    return;
  }
  if (!workerReady) {
    initScratch();
    initPyProxy();
    workerReady = true;
  }
  thread.alive = true;
  thread.suspended = false;
  // the thread's Python code is running: one entry, like a call from JS
  jspi.depth = 1;
  jspi.canSuspend = false;
  // (emscripten sets this when it started the thread through
  // WebAssembly.promising)
  const stackBase = wasmExports.emscripten_stack_get_base;
  // (JSPI switched off in the main thread, Module._jspi_disable: the flag
  // lives in the shared memory)
  jspi.disabled = wasmExports.pyjs_jspi_disabled() !== 0;
  thread.promising =
    jspi.supported && !jspi.disabled && PThread.entryIsPromising === true && typeof stackBase === "function";
  if (thread.promising) {
    enterThreadTask(Number(stackBase()));
    wasmExports.pyjs_enter_base_task();
    jspi.canSuspend = true;
  }
  if (!hasPythonHelpers()) {
    // as bindPython (runtime.ts) does in the main thread
    const pyjs = pyimport("pyjs");
    setPythonHelpers(pyjs._then, pyjs.to_js, pyjs.core._generator_step);
    pyjs.destroy();
  }
  releaseLate();
}

/**
 * The thread of this worker ended. Whatever it left behind (handles, queued
 * callbacks, calls suspended in run_sync) is dropped: nothing may enter
 * Python here until the next thread begins.
 */
export function threadEnd(): void {
  if (!inThreadWorker) {
    return;
  }
  thread.alive = false;
  thread.generation += 1;
  thread.promising = false;
  thread.suspended = false;
  jspi.depth = 0;
  jspi.canSuspend = false;
  resetHandles();
  clearScheduledCallbacks();
  forgetSuspendedTasks();
  resetStack();
}
