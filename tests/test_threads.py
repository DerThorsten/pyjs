"""Python threads (a runtime built with threads: `pixi run -e threads test ...`).

Every Python thread but the main one is a web worker of its own (emscripten
pthreads, src/js/thread.ts): the Python objects are shared, the JavaScript
objects are not. What is tested here:

- threads run while the main thread runs (not only start and join), up to
  the size of the worker pool; one more is an error, not a deadlock
- JavaScript from a thread (its own objects, its own globalThis), callbacks
  from JavaScript into Python there, and a JSProxy of another thread raising
- promises in a thread: `run_sync` / `await` with JSPI, the error without
- the GIL: both sides calling JavaScript and Python at the same time, one
  side suspended or in its event loop while the other runs
- strings, which JavaScript decodes from shared memory
- what a thread leaves behind when it ends, and the reuse of its worker
- a shared library loaded while threads run
- `threading` / `queue` / `concurrent.futures` / asyncio between threads

The main thread must never wait for something that needs its own event loop
(see `in_thread_async`). Every wait has a timeout: a deadlock fails the test
instead of hanging the run.

In a runtime without threads all of this is skipped; tests/test_no_threads.py
is its counterpart there.
"""

import _thread
import asyncio
import concurrent.futures
import gc
import importlib.util
import os
import queue
import shutil
import sys
import tempfile
import threading
import time

import pytest

import pyjs
from helpers import handle_count, requires_jspi, requires_threads
from pyjs import js
from pyjs.core import _module
from pyjs.error_handling import JSException

pytestmark = requires_threads

# seconds: only a hang guard, far above what any wait here needs
TIMEOUT = 60

OTHER_THREAD = "belongs to another thread"


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------
def spawn(fn, *args):
    """start `fn(*args)` in a thread: (the thread, where its outcome goes)"""
    box = {}

    def target():
        try:
            box["value"] = fn(*args)
        except BaseException as error:  # noqa: BLE001  (raised again in the test)
            box["error"] = error

    thread = threading.Thread(target=target)
    thread.start()
    return thread, box


def outcome(thread, box):
    """what `fn` of `spawn` returned; its exception is raised here"""
    thread.join(TIMEOUT)
    assert not thread.is_alive(), "the thread did not finish (deadlock?)"
    if "error" in box:
        raise box["error"]
    return box["value"]


def in_thread(fn, *args):
    """`fn(*args)` in a thread while this one waits for it (blocked: its
    event loop does not run)"""
    return outcome(*spawn(fn, *args))


async def in_thread_async(fn, *args):
    """`fn(*args)` in a thread while this (the main) thread is in its event
    loop: for what needs the main thread there (starting a thread from a
    thread, `call_soon_threadsafe`)"""
    thread, box = spawn(fn, *args)
    deadline = time.monotonic() + TIMEOUT
    while thread.is_alive() and time.monotonic() < deadline:
        await asyncio.sleep(0.005)
    return outcome(thread, box)


def workers():
    """the web workers of the pool: (free, running a thread)"""
    counts = _module._thread_workers()
    return int(counts.unused), int(counts.running)


async def free_workers():
    """The number of free workers once no thread runs any more. The worker of
    a thread nobody joined comes back when the main thread's event loop
    handled the thread's end: so this waits there."""
    deadline = time.monotonic() + TIMEOUT
    while True:
        unused, running = workers()
        if running == 0:
            return unused
        assert time.monotonic() < deadline, f"{running} worker(s) still run a thread"
        await asyncio.sleep(0.005)


def js_sleep():
    """a JavaScript function of the calling thread: sleep(ms) -> promise"""
    return js.Function("ms", "return new Promise((resolve) => setTimeout(resolve, ms));")


def at_once(n, fn):
    """`fn(i)` in `n` threads that are all alive at the same time (each waits
    for the others before it starts): the results, in order"""
    barrier = threading.Barrier(n)

    def body(i):
        barrier.wait(TIMEOUT)
        return fn(i)

    started = [spawn(body, i) for i in range(n)]
    return [outcome(thread, box) for thread, box in started]


# ---------------------------------------------------------------------------
# the runtime
# ---------------------------------------------------------------------------
def test_runtime_has_threads():
    assert sys._emscripten_info.pthreads
    # shared memory needs a cross-origin isolated page (COOP / COEP headers)
    assert js.crossOriginIsolated is True
    unused, running = workers()
    assert unused >= 1, "no worker pool: Thread.start() would never return"
    assert running == 0


async def test_cpu_count_fits_the_worker_pool():
    """Libraries size their thread pools by the number of cores. With a fixed
    pool of workers that is too many, so emscripten (emscripten-forge patch
    0018) reports half of the pool, at most the real number of cores and at
    least 1, or the Module option `numLogicalCores`: the same in every thread.

    (the driver sets the options: `--option pool=8`, `--option cores=3`)"""
    reported = getattr(_module.PThread, "numLogicalCores", None)
    if reported is None:
        pytest.skip("the runtime was linked with an emscripten without patch 0018")
    pool = await free_workers()
    override = getattr(_module, "numLogicalCores", None)
    if override is None:
        expected = max(1, min(int(js.navigator.hardwareConcurrency), pool // 2))
    else:
        expected = int(override)
    assert os.cpu_count() == expected
    assert in_thread(os.cpu_count) == expected
    assert at_once(pool, lambda i: os.cpu_count()) == [expected] * pool


# ---------------------------------------------------------------------------
# threads run
# ---------------------------------------------------------------------------
def test_thread_runs_while_the_main_thread_computes():
    """The main thread never waits and never goes back to its event loop, and
    still sees the thread make progress: the thread really runs next to it."""
    counter = [0]
    stop = threading.Event()

    def count():
        while not stop.is_set():
            counter[0] += 1

    thread = threading.Thread(target=count)
    thread.start()
    seen = set()
    deadline = time.monotonic() + TIMEOUT
    try:
        while len(seen) < 20 and time.monotonic() < deadline:
            seen.add(counter[0])
    finally:
        stop.set()
        thread.join(TIMEOUT)
    assert not thread.is_alive()
    assert len(seen) >= 20, "the thread made no progress while the main thread ran"


def test_main_and_thread_take_turns():
    """strict ping-pong through two events: each side runs when the other
    one says so"""
    ping, pong = threading.Event(), threading.Event()
    rounds = 50
    log = []

    def player():
        for i in range(rounds):
            assert ping.wait(TIMEOUT)
            ping.clear()
            log.append(("thread", i))
            pong.set()

    thread, box = spawn(player)
    for i in range(rounds):
        log.append(("main", i))
        ping.set()
        assert pong.wait(TIMEOUT), "the thread did not answer"
        pong.clear()
    outcome(thread, box)
    assert log == [(who, i) for i in range(rounds) for who in ("main", "thread")]


def test_as_many_threads_as_the_pool_has_workers():
    """all workers of the pool run a thread at the same time, each using
    JavaScript; again and again (the workers are reused)"""
    n = workers()[0]
    for round_ in range(3):
        results = at_once(n, lambda i: (threading.get_ident(), js.Math.imul(i + 1, 7)))
        assert [value for _, value in results] == [(i + 1) * 7 for i in range(n)]
        idents = {ident for ident, _ in results}
        assert len(idents) == n and threading.get_ident() not in idents
        # joined threads gave their workers back, without the event loop
        assert workers() == (n, 0), f"round {round_}"


async def test_one_thread_more_than_the_pool_raises():
    """The workers are created when the runtime starts. With all of them
    busy, one more thread is an error at once (not a thread that never
    starts); when a worker is free again, threads start again."""
    n = await free_workers()
    release = threading.Event()
    running = [spawn(release.wait, TIMEOUT) for _ in range(n)]
    try:
        assert workers() == (0, n)
        extra = threading.Thread(target=lambda: None)
        with pytest.raises(RuntimeError, match="can't start new thread"):
            extra.start()
    finally:
        release.set()
    assert all(outcome(thread, box) for thread, box in running)
    assert await free_workers() == n
    assert in_thread(lambda: js.Math.max(1, 2)) == 2


async def test_thread_nobody_joins_gives_its_worker_back():
    """a daemon thread that is never joined: its worker is free again when
    the thread has ended and the Thread object is gone"""
    n = await free_workers()
    done = threading.Event()
    thread = threading.Thread(target=lambda: done.set() if js.Math.abs(-1) == 1 else None, daemon=True)
    thread.start()
    assert thread.daemon
    deadline = time.monotonic() + TIMEOUT
    while not done.is_set() and time.monotonic() < deadline:
        await asyncio.sleep(0.005)
    assert done.is_set()
    del thread
    gc.collect()
    assert await free_workers() == n


async def test_many_short_threads_reuse_the_workers():
    """far more threads than workers, one after the other, each using
    JavaScript: no worker is lost"""
    n = await free_workers()
    for i in range(10 * n):
        assert in_thread(lambda: js.Math.imul(i, 3)) == 3 * i
    assert await free_workers() == n


def test_exception_in_a_thread():
    """an exception nobody catches ends the thread (threading.excepthook),
    nothing else: the next thread works"""
    caught = []
    hook = threading.excepthook
    threading.excepthook = caught.append
    try:
        thread = threading.Thread(target=lambda: 1 / 0)
        thread.start()
        thread.join(TIMEOUT)
    finally:
        threading.excepthook = hook
    assert not thread.is_alive()
    assert len(caught) == 1
    assert caught[0].exc_type is ZeroDivisionError and caught[0].thread is thread
    assert in_thread(lambda: js.Math.max(1, 2)) == 2


async def test_thread_starts_a_thread():
    """A thread is always created by the main thread (it owns the workers):
    a thread starting a thread needs the main thread in its event loop."""

    def outer():
        return in_thread(lambda: js.Math.max(3, 4)) + 1

    assert await in_thread_async(outer) == 5


# ---------------------------------------------------------------------------
# JavaScript from a thread
# ---------------------------------------------------------------------------
def test_javascript_from_a_thread():
    """get / set / delete / call / new / index / iterate / convert: the same
    as in the main thread, with objects made in the thread"""

    def body():
        out = {}
        out["call"] = js.Math.sqrt(16)
        obj = js.Object.new()
        obj.answer = 42
        out["get"] = obj.answer
        out["missing"] = hasattr(obj, "nope")
        del obj.answer
        out["deleted"] = hasattr(obj, "answer")
        array = js.Array.new(1, 2, 3)
        array.push(4)
        out["array"] = list(array)
        out["index"] = array[1]
        out["len"] = len(array)
        mapping = js.Map.new()
        mapping.set("key", "value")
        out["map"] = mapping.get("key")
        out["function"] = js.Function("a", "b", "return a + b;")(1, 2)
        out["new"] = js.Date.new(5).getTime()
        out["roundtrip"] = pyjs.to_py(pyjs.to_js({"a": [1, 2, {"b": None}], "c": "text"}))
        out["json"] = js.JSON.stringify(pyjs.to_js({"x": [1, "two"]}))
        out["run_js"] = pyjs.run_js("6 * 7")
        out["bytes"] = bytes(js.Uint8Array.new(pyjs.to_js([1, 2, 255])).to_py())
        return out

    assert in_thread(body) == {
        "call": 4,
        "get": 42,
        "missing": False,
        "deleted": False,
        "array": [1, 2, 3, 4],
        "index": 2,
        "len": 4,
        "map": "value",
        "function": 3,
        "new": 5,
        "roundtrip": {"a": [1, 2, {"b": None}], "c": "text"},
        "json": '{"x":[1,"two"]}',
        "run_js": 42,
        "bytes": b"\x01\x02\xff",
    }


def test_global_this_of_a_thread_is_its_worker():
    """`js` (globalThis) and the emscripten Module work in every thread and
    mean the objects of that thread: a web worker, not the page"""

    def body():
        js.globalThis.__pyjs_thread_marker = "thread"
        try:
            return (
                str(js.globalThis.constructor.name),
                hasattr(js, "document"),
                js.__pyjs_thread_marker,
                js.crossOriginIsolated,
                bool(_module._jspi_enabled()) == pyjs.jspi_enabled(),
            )
        finally:
            del js.globalThis.__pyjs_thread_marker

    name, has_document, marker, isolated, module_works = in_thread(body)
    assert name == "DedicatedWorkerGlobalScope"
    assert not has_document
    assert marker == "thread"
    assert isolated is True
    assert module_works
    # (the main thread's globalThis is another object)
    assert not hasattr(js, "__pyjs_thread_marker")


def test_javascript_calls_python_in_a_thread():
    """callbacks from JavaScript run in the thread that called JavaScript;
    Python exceptions go through JavaScript and come back"""

    def body():
        seen = []

        def callback(x):
            seen.append(threading.get_ident())
            return x * 2

        doubled = list(js.Function("f", "return [1, 2, 3].map((x) => f(x));")(callback))

        def fail():
            raise KeyError("from python")

        try:
            js.Function("f", "return f();")(fail)
            raised = None
        except KeyError as error:
            raised = error.args

        # a proxy JavaScript keeps and calls later
        proxy = pyjs.create_proxy(callback)
        holder = js.Function("f", "return {call: (x) => f(x)};")(proxy)
        later = holder.call(21)
        proxy.destroy()
        return doubled, seen == [threading.get_ident()] * 4, raised, later

    assert in_thread(body) == ([2, 4, 6], True, ("from python",), 42)


def test_object_of_the_main_thread_cannot_be_used_in_a_thread():
    """A JSProxy only works in the thread that made it: in another thread
    every use raises (its handle would mean some other object there), and
    the object itself is untouched."""
    obj = js.Object.new()
    obj.value = 1
    function = js.Function("return 5;")
    array = js.Array.new(1, 2)

    def body():
        errors = {}

        def check(name, action):
            try:
                action()
            except RuntimeError as error:
                errors[name] = str(error)
            else:
                errors[name] = "no error"

        check("getattr", lambda: obj.value)
        check("setattr", lambda: setattr(obj, "value", 2))
        check("delattr", lambda: delattr(obj, "value"))
        check("call", function)
        check("index", lambda: array[0])
        check("len", lambda: len(array))
        check("iterate", lambda: list(array))
        check("argument", lambda: js.Object.keys(obj))
        check("to_py", lambda: pyjs.to_py(obj))
        check("to_js", lambda: pyjs.to_js([obj]))
        check("store", lambda: setattr(js.Object.new(), "other", obj))
        return errors, repr(obj)

    errors, text = in_thread(body)
    for name, message in errors.items():
        assert OTHER_THREAD in message, f"{name}: {message}"
    # (repr must not raise: tracebacks and logs show it)
    assert text == "<JSProxy of an object of another thread>"
    assert obj.value == 1 and function() == 5 and list(array) == [1, 2]


def test_object_of_a_thread_cannot_be_used_in_the_main_thread():
    # (once before counting: the attribute names used below are cached, as
    # handles)
    js.Object.keys(js.Object.new())
    # (and the garbage of earlier tests is gone: it holds handles too)
    gc.collect()
    before = handle_count()
    made = in_thread(lambda: (js.Object.new(), js.Function("return 1;")))
    obj, function = made
    with pytest.raises(RuntimeError, match=OTHER_THREAD):
        obj.value
    with pytest.raises(RuntimeError, match=OTHER_THREAD):
        function()
    with pytest.raises(RuntimeError, match=OTHER_THREAD):
        js.Object.keys(obj)
    assert repr(obj) == "<JSProxy of an object of another thread>"
    # dropped here, after its thread ended: nothing to release, nothing of
    # the main thread is touched
    del made, obj, function
    gc.collect()
    assert handle_count() == before


@requires_jspi
def test_proxy_dropped_in_another_thread_is_released_by_its_owner():
    """A JSProxy of a thread dies in the main thread: the handle is given
    back by its own thread, when that is back in its event loop."""
    handed = queue.Queue()
    dropped = threading.Event()

    def body():
        sleep = js_sleep()
        # (everything once before counting: attribute names are cached, as
        # handles)
        js.Object.new()
        pyjs.run_sync(sleep(1))
        handle_count()
        before = handle_count()
        obj = js.Object.new()
        held = handle_count()
        handed.put(obj)
        del obj
        assert dropped.wait(TIMEOUT)
        kept = handle_count()
        for _ in range(200):
            if handle_count() == before:
                break
            pyjs.run_sync(sleep(1))
        return held - before, kept - before, handle_count() - before

    thread, box = spawn(body)
    obj = handed.get(timeout=TIMEOUT)
    del obj
    gc.collect()
    dropped.set()
    # held by the thread; still held after the main thread dropped it (the
    # thread was not in its event loop); released there
    assert outcome(thread, box) == (1, 1, 0)


def test_javascript_error_of_a_thread_keeps_its_texts():
    """A JSException raised in a thread and looked at in another one: name,
    message and stack are Python strings and still there; the JavaScript
    Error object stayed in its thread."""

    def body():
        js.Function("throw new TypeError('bad thing');")()

    with pytest.raises(JSException) as info:
        in_thread(body)
    error = info.value
    assert isinstance(error, RuntimeError)
    assert str(error) == "TypeError: bad thing"
    assert error.name == "TypeError"
    assert error.message == "bad thing"
    assert isinstance(error.stack, str) and "TypeError: bad thing" in error.stack
    # other properties of the Error object: not reachable here, as a missing
    # attribute (not as "belongs to another thread")
    with pytest.raises(AttributeError):
        error.cause
    assert not hasattr(error, "lineNumber")
    assert repr(error.js_error) == "<JSProxy of an object of another thread>"
    # and it cannot be thrown into this thread's JavaScript
    with pytest.raises(RuntimeError, match=OTHER_THREAD):
        js.Function("e", "throw e;")(error)


# ---------------------------------------------------------------------------
# promises in a thread
# ---------------------------------------------------------------------------
@requires_jspi
def test_run_sync_in_a_thread():
    """With JSPI a thread can wait for a promise: the thread is suspended and
    the event loop of its worker runs meanwhile (timers, callbacks into
    Python in that thread)."""

    def body():
        assert pyjs.jspi_enabled() and pyjs.can_run_sync()
        sleep = js_sleep()
        order = []
        ident = threading.get_ident()
        js.setTimeout(pyjs.create_once_callable(lambda: order.append(threading.get_ident() == ident)), 0)
        value = pyjs.run_sync(js.Promise.resolve(7))
        start = time.monotonic()
        pyjs.run_sync(sleep(30))
        waited = time.monotonic() - start
        order.append("resumed")
        doubled = pyjs.run_sync(js.Function("x", "return (async () => { await null; return x * 2; })();")(21))
        # a Python awaitable: it gets an event loop of its own
        slept = pyjs.run_sync(asyncio.sleep(0.01, "slept"))
        return value, waited, order, doubled, slept

    value, waited, order, doubled, slept = in_thread(body)
    assert value == 7
    assert waited >= 0.025
    # the timer's callback ran in the thread, while that was suspended
    assert order == [True, "resumed"]
    assert doubled == 42
    assert slept == "slept"


@requires_jspi
def test_asyncio_in_a_thread_awaits_javascript_promises():
    """`asyncio.run` in a thread: a blocking event loop that can await
    JavaScript promises (suspended while it has nothing to do)"""

    def body():
        async def main():
            sleep = js_sleep()
            await sleep(5)
            response = await js.fetch(js.URL.new("/test-data/all_bytes.bin", js.location.href).href)
            data = (await response.arrayBuffer()).to_py().tobytes()
            both = await asyncio.gather(asyncio.sleep(0.01, "python"), sleep(1))
            return response.status, data == bytes(range(256)) * 256, both[0]

        return asyncio.run(main())

    assert in_thread(body) == (200, True, "python")


@requires_jspi
def test_rejected_promise_in_a_thread_is_a_python_exception():
    def body():
        pyjs.run_sync(js.Function("return Promise.reject(new RangeError('out of range'));")())

    with pytest.raises(JSException) as info:
        in_thread(body)
    error = info.value
    assert (error.name, error.message, str(error)) == ("RangeError", "out of range", "RangeError: out of range")
    assert isinstance(error.stack, str) and "RangeError: out of range" in error.stack

    def awaiting():
        async def main():
            try:
                await js.Function("return Promise.reject(new Error('awaited'));")()
            except JSException as error:
                return error.message
            return None

        return asyncio.run(main())

    assert in_thread(awaiting) == "awaited"


def test_thread_without_jspi_cannot_wait_for_promises():
    """Without JSPI a thread blocks its worker while it runs: a promise could
    never settle. Waiting for one raises; everything else works."""
    if pyjs.jspi_enabled():
        pytest.skip("JSPI is on")

    def body():
        out = {"enabled": pyjs.jspi_enabled(), "can_run_sync": pyjs.can_run_sync()}
        try:
            pyjs.run_sync(js.Promise.resolve(1))
        except RuntimeError as error:
            out["run_sync"] = str(error)

        async def waits():
            return await js.Promise.resolve(1)

        try:
            asyncio.run(waits())
        except RuntimeError as error:
            out["await"] = str(error)

        async def timers():
            await asyncio.sleep(0.01)
            return "slept"

        out["asyncio"] = asyncio.run(timers())
        out["javascript"] = js.Math.sqrt(9)
        return out

    out = in_thread(body)
    assert out["enabled"] is False and out["can_run_sync"] is False
    assert "run_sync requires JSPI" in out["run_sync"]
    assert "a JavaScript promise cannot be awaited in this thread" in out["await"]
    assert out["asyncio"] == "slept"
    assert out["javascript"] == 3


# ---------------------------------------------------------------------------
# the GIL
# ---------------------------------------------------------------------------
def _calls_both_ways(start, rounds=20, n=150):
    """Python -> JavaScript -> Python, many times: returns the sum JavaScript
    computed from the results of the Python callback, and the number of
    callbacks"""
    calls = [0]

    def callback(x):
        calls[0] += 1
        return x + 1

    loop = js.Function("f", "n", "let s = 0; for (let i = 0; i < n; i++) { s += f(i); } return s;")
    start.wait(TIMEOUT)
    total = 0
    for _ in range(rounds):
        total += loop(callback, n)
    return total, calls[0]


_BOTH_WAYS = (20 * sum(range(1, 151)), 20 * 150)


def test_main_and_threads_call_javascript_and_python_at_the_same_time():
    """the main thread and two threads, each in its own JavaScript, calling
    back into Python (every callback takes the GIL): no deadlock, no lost
    call"""
    start = threading.Barrier(3)
    threads = [spawn(_calls_both_ways, start) for _ in range(2)]
    assert _calls_both_ways(start) == _BOTH_WAYS
    for thread, box in threads:
        assert outcome(thread, box) == _BOTH_WAYS


async def test_main_event_loop_and_thread_interleave():
    """the main thread in its event loop (the GIL is given up between its
    steps and taken again by each) while a thread calls JavaScript and
    Python"""
    start = threading.Barrier(2)
    thread, box = spawn(_calls_both_ways, start)
    start.wait(TIMEOUT)
    increment = js.Function("f", "x", "return f(x);")
    steps = 0
    deadline = time.monotonic() + TIMEOUT
    while thread.is_alive() and time.monotonic() < deadline:
        steps = increment(lambda x: x + 1, steps)
        await asyncio.sleep(0)
    assert outcome(thread, box) == _BOTH_WAYS
    assert steps >= 1


async def test_thread_result_wakes_the_main_event_loop():
    """`call_soon_threadsafe` from a thread into the main thread's loop"""
    loop = asyncio.get_running_loop()
    future = loop.create_future()

    def compute():
        loop.call_soon_threadsafe(future.set_result, sum(i * i for i in range(100_000)))

    thread, box = spawn(compute)
    assert await asyncio.wait_for(future, TIMEOUT) == sum(i * i for i in range(100_000))
    outcome(thread, box)


@requires_jspi
async def test_main_thread_suspended_while_a_thread_computes():
    """The main thread blocks in `run_sync` (suspended, the GIL is free)
    until a thread has computed the result."""
    loop = asyncio.get_running_loop()
    future = loop.create_future()

    def compute():
        loop.call_soon_threadsafe(future.set_result, sum(i * i for i in range(100_000)))

    thread, box = spawn(compute)
    assert pyjs.run_sync(future) == sum(i * i for i in range(100_000))
    outcome(thread, box)


def test_thread_waits_in_its_event_loop_until_the_main_thread_wakes_it():
    """The reverse: a thread waits in its event loop (suspended with JSPI,
    blocked without) while the main thread computes, and is woken by
    `call_soon_threadsafe` from there."""
    ready = threading.Event()
    state = {}

    def body():
        async def main():
            state["loop"] = asyncio.get_running_loop()
            state["future"] = state["loop"].create_future()
            ready.set()
            return await state["future"]

        return asyncio.run(main())

    thread, box = spawn(body)
    assert ready.wait(TIMEOUT)
    value = sum(i * i for i in range(100_000))
    state["loop"].call_soon_threadsafe(state["future"].set_result, value)
    assert outcome(thread, box) == value


# ---------------------------------------------------------------------------
# strings (decoded by JavaScript from shared memory)
# ---------------------------------------------------------------------------
STRINGS = [
    "",
    "ascii",
    "äöü ß",
    "日本語のテキスト",
    "😀 𝄞 🧵 surrogate pairs",
    "x" * 100_000,
    "é😀漢" * 50_000,
]


def _strings_both_ways():
    identity = js.Function("s", "return s;")
    length = js.Function("s", "return s.length;")
    twice = js.Function("s", "return s + s;")
    out = []
    for text in STRINGS:
        utf16_units = len(text.encode("utf-16-le")) // 2
        out.append(identity(text) == text and length(text) == utf16_units and twice(text) == text + text)
    made = js.String.fromCodePoint(0x1F600, 0xE9, 0x6F22)
    as_key = pyjs.to_py(pyjs.to_js({"ключ😀": "значение"}))
    into_python = js.Function("f", "return f('从 JavaScript 😀');")(lambda text: text[::-1])
    return out, made, as_key, into_python


def test_strings_in_both_directions():
    expected = ([True] * len(STRINGS), "😀é漢", {"ключ😀": "значение"}, "😀 tpircSavaJ 从")
    assert _strings_both_ways() == expected
    assert in_thread(_strings_both_ways) == expected


# ---------------------------------------------------------------------------
# what a thread leaves behind
# ---------------------------------------------------------------------------
@requires_jspi
def test_thread_that_ends_with_a_suspended_call_leaves_a_clean_worker():
    """A call from JavaScript into the thread is suspended in `run_sync`
    (forever) when the thread ends. It is dropped with the thread: the next
    threads on that worker find nothing of it."""

    def leave_behind():
        sleep = js_sleep()
        never = js.Function("return new Promise(() => {});")()
        steps = []

        def stuck():
            steps.append("started")
            pyjs.run_sync(never)
            steps.append("resumed")

        js.Function("f", "f.callPromising();")(pyjs.create_proxy(stuck))
        # (the call starts in the worker's event loop, while this waits)
        for _ in range(200):
            if steps:
                break
            pyjs.run_sync(sleep(1))
        return steps, int(_module._jspi_suspended_count())

    assert in_thread(leave_behind) == (["started"], 1)

    def fresh(_):
        suspended = int(_module._jspi_suspended_count())
        return suspended, handle_count(), pyjs.run_sync(js.Promise.resolve(1))

    # all workers at once: the one of the thread above is among them
    results = at_once(workers()[0], fresh)
    assert {suspended for suspended, _, _ in results} == {0}
    assert len({handles for _, handles, _ in results}) == 1, "a worker kept handles of an earlier thread"
    assert {value for _, _, value in results} == {1}


def test_handles_of_a_thread_end_with_it():
    """each thread starts with an empty handle table, whatever the thread
    before it on that worker left there"""

    def count(_):
        return handle_count()

    n = workers()[0]
    clean = at_once(n, count)
    keep = []

    def leave(_):
        keep.extend(js.Object.new() for _ in range(100))

    at_once(n, leave)
    assert at_once(n, count) == clean
    gc.collect()
    main_before = handle_count()
    del keep[:]
    gc.collect()
    assert handle_count() == main_before


# ---------------------------------------------------------------------------
# shared libraries loaded while threads run
# ---------------------------------------------------------------------------
async def test_library_loaded_while_threads_on_reused_workers_wait():
    """A shared library that the main thread loads (dlopen, at `import`) is
    loaded into every running thread too (each has its own function table),
    also into a thread on a worker, and at a memory address, that an earlier
    thread used.

    (emscripten skipped such a thread: it took it for the earlier, finished
    one. A call into the library then traps there with "table index is out of
    bounds" while holding the GIL, and everything hangs: so the threads first
    look whether their worker has the library.)"""
    spec = importlib.util.find_spec("xxsubtype")
    if spec is None or not spec.origin.endswith(".so"):
        pytest.skip("needs the extension module xxsubtype (python-test-modules) as shared library")
    # the libraries of the installed packages are loaded when the runtime
    # starts: a copy at another path is a library nobody has loaded yet
    path = shutil.copy(spec.origin, tempfile.mkdtemp())
    spec = importlib.util.spec_from_file_location("xxsubtype", path)

    n = await free_workers()
    # every worker has run a thread that ended and was joined ...
    at_once(n, lambda i: None)
    # ... and the main thread has read what the workers posted about that
    await asyncio.sleep(0.05)

    jobs, results = queue.Queue(), queue.Queue()

    def serve():
        while (job := jobs.get(timeout=TIMEOUT)) is not None:
            results.put(job())

    threads = [spawn(serve) for _ in range(n)]
    try:
        await asyncio.sleep(0.05)
        # the main thread loads the library
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        assert module.spamlist([1, 2]).getstate() == 0
        # (the barrier: every thread takes one job)
        together = threading.Barrier(n)

        def job():
            together.wait(TIMEOUT)
            # (emscripten's list of the libraries of this worker)
            if not js.Reflect.has(_module.LDSO.loadedLibsByName, path):
                return "the library is not loaded in this thread"
            return module.spamlist([1, 2]).getstate()

        for _ in range(n):
            jobs.put(job)
        answers = [results.get(timeout=TIMEOUT) for _ in range(n)]
    finally:
        for _ in range(n):
            jobs.put(None)
    for thread, box in threads:
        outcome(thread, box)
    assert js.Reflect.has(_module.LDSO.loadedLibsByName, path)
    assert answers == [0] * n


# Two shared libraries (wasm32, built with threads), the second needs the
# first:
#   libpyjs_test_needed.so:  int pyjs_test_needed_value(void) { return 42; }
#   pyjs_test_needs.so:      a python module, value() returns
#                            pyjs_test_needed_value()
# built with `emcc -pthread -fPIC -O1 -sSIDE_MODULE=1`, the second with the
# first on its command line.
NEEDED_SO = (
    "AGFzbQEAAAAAGAhkeWxpbmsuMAEEAAAAAAYHBndhc20zMgEOA2AAAX9gAABgAn9/AX8CRwMDZW52"
    "Bm1lbW9yeQIDAICABANlbnYMcHRocmVhZF9zZWxmAAADZW52G2Vtc2NyaXB0ZW5fYnVpbHRpbl9t"
    "ZW1hbGlnbgACAwUEAQABAAYGAX8BQQALB1wEEV9fd2FzbV9jYWxsX2N0b3JzAAIWcHlqc190ZXN0"
    "X25lZWRlZF92YWx1ZQADFF9lbXNjcmlwdGVuX3Rsc19mcmVlAAQUX2Vtc2NyaXB0ZW5fdGxzX2lu"
    "aXQABQo9BAIACwQAQSoLAgALMAEDf0EAIQAQACIBKAJkIgIEQCABQQA2AmQgAg8LIwAEf0EBJABB"
    "AEEAEAEFIAALCw=="
)
NEEDS_SO = (
    "AGFzbQEAAAAAMwhkeWxpbmsuMAEFlAEEAQACGAEWbGlicHlqc190ZXN0X25lZWRlZC5zbwYHBndh"
    "c20zMgETBGAAAX9gAABgAX8Bf2ACf38BfwLcAQkDZW52Bm1lbW9yeQIDAYCABANlbnYZX19pbmRp"
    "cmVjdF9mdW5jdGlvbl90YWJsZQFwAAEDZW52DV9fbWVtb3J5X2Jhc2UDfwADZW52DF9fdGFibGVf"
    "YmFzZQN/AANlbnYQUHlNb2R1bGVEZWZfSW5pdAACA2VudhZweWpzX3Rlc3RfbmVlZGVkX3ZhbHVl"
    "AAADZW52D1B5TG9uZ19Gcm9tTG9uZwACA2VudgxwdGhyZWFkX3NlbGYAAANlbnYbZW1zY3JpcHRl"
    "bl9idWlsdGluX21lbWFsaWduAAMDCAcBAQEAAwEABgYBfwFBAAsHdwURX193YXNtX2NhbGxfY3Rv"
    "cnMABRZQeUluaXRfcHlqc190ZXN0X25lZWRzAAgUX2Vtc2NyaXB0ZW5fdGxzX2ZyZWUAChRfZW1z"
    "Y3JpcHRlbl90bHNfaW5pdAALGF9fd2FzbV9hcHBseV9kYXRhX3JlbG9jcwAGCAEHCQcBACMBCwEJ"
    "DAECCvABBwIAC0cAIwAjADYCNCMAIwBBFWo2AjgjAEFAayMAQeAAajYCACMAIwBBgAFqNgJEIwAj"
    "AEEQajYCYCMAIwE2AmQjACMAQRVqNgJsC14BAX8CQAJAAkAjAEGQAWoiAEEAQQH+SAIADgIAAQIL"
    "IwBBAEEW/AgAACMAQSBqQQBB8AD8CAEAIABBAv4XAgAgAEF//gACABoMAQsgAEEBQn/+AQIAGgv8"
    "CQD8CQELCQAjAEEgahAACwYAEAEQAgsCAAswAQN/QQAhABADIgEoAmQiAgRAIAFBADYCZCACDwsj"
    "AgR/QQEkAkEAQQAQBAUgAAsLC4sBAgEWcHlqc190ZXN0X25lZWRzAHZhbHVlAAFwAAAAcAAAAAAA"
    "AAAAAAAAAAAAAAAAAAAAFQAAAAAAAABgAAAAgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABAA"
    "AAAAAAAABAAAABUAAAAAAAAAAAAAAAAAAAAAAAAABAAAAAEAAAAAAAAAAAAAAA=="
)


def test_library_loaded_while_threads_start():
    """The main thread loads a library while threads start. A thread that
    starts loads every library the program has; one of them needs another
    one (found on LD_LIBRARY_PATH), which the thread reads through the main
    thread.

    (While it waited for that, the thread also served the main thread's
    request to load the new library, which went through the same list: it
    took the library it was just reading for loaded and failed on the next
    one, "undefined symbol", which then stayed unusable in that thread.)"""
    if sys.maxsize > 2**32:
        pytest.skip("the libraries of this test are wasm32")
    # (fixed in emscripten's libc by emscripten-forge patch 0019, which
    # nothing shows at run time: patch 0018 of the same build does. Without
    # the fix the test hangs.)
    if getattr(_module.PThread, "numLogicalCores", None) is None:
        pytest.skip("the runtime was linked with an emscripten without patches 0018 / 0019")
    import base64

    def write(name):
        folder = tempfile.mkdtemp()
        with open(os.path.join(folder, name), "wb") as file:
            file.write(base64.b64decode(NEEDS_SO if name == "pyjs_test_needs.so" else NEEDED_SO))
        return folder

    def load(folder):
        path = os.path.join(folder, "pyjs_test_needs.so")
        spec = importlib.util.spec_from_file_location("pyjs_test_needs", path)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return path, module

    def usable(path):
        # (emscripten's entry for a library of this worker has its exports
        # once the library is loaded)
        code = "return typeof module.LDSO.loadedLibsByName[path]?.exports === 'object';"
        return js.Function("module", "path", code)(_module, path)

    needed = write("libpyjs_test_needed.so")
    before = os.environ.get("LD_LIBRARY_PATH", "")
    os.environ["LD_LIBRARY_PATH"] = f"{needed}:{before}"
    try:
        path, module = load(write("pyjs_test_needs.so"))
        assert module.value() == 42
        another = write("pyjs_test_needs.so")

        go = threading.Event()
        answers = queue.Queue()

        def body():
            go.wait(TIMEOUT)
            if not usable(path):
                answers.put("the library is not usable in this thread")
            else:
                answers.put(module.value())

        n, _ = workers()
        # (not threading.Thread: its start() waits until the thread runs)
        threads = [_thread.start_joinable_thread(body) for _ in range(n)]
        # the main thread loads a library right away
        assert load(another)[1].value() == 42
        go.set()
        for thread in threads:
            thread.join(TIMEOUT)
        assert [answers.get(timeout=TIMEOUT) for _ in range(n)] == [42] * n
    finally:
        os.environ["LD_LIBRARY_PATH"] = before


def test_function_looked_up_with_dlsym_is_in_the_table_of_a_thread():
    """A function that is looked up by name (dlsym, here by ctypes) and was
    never used as a pointer gets a new slot in the function table. Each
    thread has its own table and has to get the same slot.

    (With wasm64 emscripten did not record the lookup: the tables of the
    other threads stayed one slot short, a call through the pointer trapped
    there with "table index is out of bounds"; emscripten-forge patch 0020.
    So the thread looks at its table before it calls.)"""
    import ctypes

    table_length = "return Number(module.wasmTable.length);"
    libc = ctypes.CDLL(None)
    for name in ("emscripten_get_heap_max", "emscripten_stack_get_free", "emscripten_get_heap_size", "getppid"):
        before = js.Function("module", table_length)(_module)
        function = getattr(libc, name)
        if js.Function("module", table_length)(_module) > before:
            break
    else:
        pytest.skip("found no function that is not in the table yet")
    function.restype = ctypes.c_size_t
    slot = ctypes.cast(function, ctypes.c_void_p).value

    def call():
        if js.Function("module", table_length)(_module) <= slot:
            return "the function is not in the table of this thread"
        return function()

    assert function() > 0
    answer = in_thread(call)
    assert isinstance(answer, int) and answer > 0, answer


# ---------------------------------------------------------------------------
# threading / queue / concurrent.futures / asyncio / time.sleep
# ---------------------------------------------------------------------------
def test_lock_with_javascript_inside():
    """a counter read, incremented by JavaScript and written back under a
    lock, by the main thread and two threads"""
    lock = threading.Lock()
    total = [0]
    rounds = 300
    start = threading.Barrier(3)

    def add():
        increment = js.Function("x", "return x + 1;")
        start.wait(TIMEOUT)
        for _ in range(rounds):
            with lock:
                total[0] = increment(total[0])

    threads = [spawn(add) for _ in range(2)]
    add()
    for thread, box in threads:
        outcome(thread, box)
    assert total[0] == 3 * rounds


def test_queue_between_threads():
    tasks, results = queue.Queue(), queue.Queue()

    def worker():
        square = js.Function("x", "return x * x;")
        while (item := tasks.get(timeout=TIMEOUT)) is not None:
            results.put((item, square(item)))

    thread, box = spawn(worker)
    for i in range(50):
        tasks.put(i)
    tasks.put(None)
    outcome(thread, box)
    assert sorted(results.queue) == [(i, i * i) for i in range(50)]


def test_thread_pool_executor():
    def fail():
        js.Function("throw new Error('pool failure');")()

    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        squares = list(pool.map(lambda x: js.Math.pow(x, 2), range(20), timeout=TIMEOUT))
        idents = set(pool.map(lambda _: threading.get_ident(), range(20), timeout=TIMEOUT))
        with pytest.raises(JSException) as info:
            pool.submit(fail).result(TIMEOUT)
    assert squares == [x * x for x in range(20)]
    assert 1 <= len(idents) <= 2 and threading.get_ident() not in idents
    assert (info.value.name, info.value.message) == ("Error", "pool failure")
    # (shutdown joined the threads)
    assert workers()[1] == 0


async def test_asyncio_to_thread():
    """`asyncio.to_thread` / `run_in_executor` of the main loop run in
    threads. Far more calls than the pool has workers: they wait for a thread
    of the loop's executor, which takes half of the workers at most, so that
    other threads can still start."""
    n = await free_workers()
    loop = asyncio.get_running_loop()
    try:
        ident, root = await asyncio.wait_for(
            asyncio.to_thread(lambda: (threading.get_ident(), js.Math.sqrt(81))), TIMEOUT
        )
        assert ident != threading.get_ident() and root == 9

        release = threading.Event()

        def held(i):
            assert release.wait(TIMEOUT)
            return i * i

        calls = [loop.run_in_executor(None, held, i) for i in range(3 * n)]
        try:
            # every call that can have a thread has one
            deadline = time.monotonic() + TIMEOUT
            while workers()[1] < max(1, n // 2) and time.monotonic() < deadline:
                await asyncio.sleep(0.005)
            for _ in range(5):
                await asyncio.sleep(0.005)
            assert workers()[1] == max(1, n // 2)
            if n > 1:
                assert in_thread(lambda: js.Math.max(1, 2)) == 2
        finally:
            release.set()
        assert await asyncio.wait_for(asyncio.gather(*calls), TIMEOUT) == [i * i for i in range(3 * n)]
    finally:
        # (the threads of an executor never end by themselves)
        await loop.shutdown_default_executor()
    assert await free_workers() == n


def test_time_sleep_in_a_thread():
    """`time.sleep` in a thread really blocks (that thread only), with and
    without JSPI"""

    def body():
        start = time.monotonic()
        time.sleep(0.05)
        return time.monotonic() - start

    thread, box = spawn(body)
    spins = 0
    while thread.is_alive() and spins < 10**9:
        spins += 1
    assert outcome(thread, box) >= 0.045
    assert spins > 0


def test_time_sleep_on_the_main_thread_lets_threads_run():
    done = threading.Event()

    def body():
        time.sleep(0.01)
        done.set()

    thread, box = spawn(body)
    deadline = time.monotonic() + TIMEOUT
    while not done.is_set() and time.monotonic() < deadline:
        time.sleep(0.005)
    assert done.is_set()
    outcome(thread, box)


# ---------------------------------------------------------------------------
# the native WebGPU wait (tests/webgpu_wait.c, as in test_webgpu_wait.py)
# ---------------------------------------------------------------------------
async def test_webgpu_wait_in_a_thread():
    """The timed wait of a native WebGPU library in a thread: the thread's
    own code suspends (twice), and can `run_sync` afterwards. The native
    call is the first thing in the thread that needs its JavaScript half.

    (async: in Chromium `navigator.gpu.requestAdapter()` of a worker only
    settles while the page's main thread is in its event loop.)"""
    if "_webgpu_wait" not in sys.builtin_module_names:
        pytest.skip("Runtime built without the WebGPU test fixture")
    if not js.Reflect.has(js.navigator, "gpu"):
        pytest.skip("navigator.gpu is unavailable")

    def body():
        import _webgpu_wait

        try:
            _webgpu_wait.wait_for_adapter()
        except RuntimeError as error:
            return f"error: {error}"
        _webgpu_wait.wait_for_adapter()
        assert pyjs.can_run_sync()
        assert pyjs.run_sync(js.Promise.resolve(3)) == 3
        return "waited"

    result = await in_thread_async(body)
    if pyjs.jspi_enabled():
        assert result == "waited"
    else:
        # (a timed wait needs JSPI: the library says so)
        assert result == "error: WebGPU instance creation failed"


async def test_webgpu_wait_on_the_main_thread_while_a_thread_runs():
    """the main thread in a native WebGPU wait (suspended, the GIL is free)
    while a thread computes"""
    if "_webgpu_wait" not in sys.builtin_module_names:
        pytest.skip("Runtime built without the WebGPU test fixture")
    if not pyjs.can_run_sync():
        pytest.skip("timed waits need JSPI")
    if not js.Reflect.has(js.navigator, "gpu"):
        pytest.skip("navigator.gpu is unavailable")
    import _webgpu_wait

    thread, box = spawn(lambda: sum(range(200_000)))
    _webgpu_wait.wait_for_adapter()
    assert await in_thread_async(lambda: None) is None
    assert outcome(thread, box) == sum(range(200_000))
