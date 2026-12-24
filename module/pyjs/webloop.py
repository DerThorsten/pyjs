# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at https://mozilla.org/MPL/2.0/.
# (a copy is distributed next to this file as webloop_LICENSE)
#
# Adapted from pyodide (https://github.com/pyodide/pyodide), modified for pyjs:
#   - WebLoop:          src/py/pyodide/webloop.py
#   - _MacrotaskQueue:  src/js/scheduler.ts (zero-delay scheduling via
#                       MessageChannel / setImmediate, Safari exclusion); the
#                       JavaScript half is pyjs' src/js/scheduler.ts
# see webloop_README.md for more info

import asyncio
import collections
import concurrent.futures
import contextvars
import os
import sys
import threading
import time
import traceback
from typing import Callable
import js
from typing import Any, Dict, List, Tuple, Union

import pyjs_core

from ._threads import THREADS as _THREADS
from ._threads import js_function
from .core import _module, can_run_sync, jspi_enabled, run_sync
from .ffi import create_proxy


def _in_thread() -> bool:
    """the caller is a Python thread other than the main one"""
    return threading.current_thread() is not threading.main_thread()


def _executor_threads() -> int:
    """How many threads the executor of the main loop may have
    (`run_in_executor` without an executor, `asyncio.to_thread`): half of the
    web workers the runtime has for threads, at least one. The default of a
    ThreadPoolExecutor is more threads than there are workers (one thread too
    many raises "can't start new thread"), and its threads never end: it
    would keep every worker, and no other thread could start."""
    workers = _module._thread_workers()
    return max(1, (int(workers.unused) + int(workers.running)) // 2)

# (what `from pyjs.webloop import *` in pyjs/__init__.py makes available as
# `pyjs.<name>`: without this list every import above would be a public
# name of pyjs, `pyjs.os`, `pyjs.sys`, ...)
__all__ = ["WebLoop", "WebLoopPolicy"]


class _MacrotaskQueue:
    """Run python callables as separate macrotasks, as soon as possible.

    Private implementation detail of ``WebLoop.call_soon``.

    ``setTimeout(cb, 0)`` is clamped to >= 4ms by browsers once timeouts are
    nested 5 or more levels deep, which an asyncio loop does all the time
    (every ``await asyncio.sleep(0)``, every task wake-up, ...). Instead, each
    ``push`` posts one message on a private ``MessageChannel`` (in node:
    ``setImmediate``). These run as macrotasks (so the browser can still
    render / handle events in between) and in order, so the pushed callables
    run FIFO, one per macrotask.

    The channel is the one of pyjs' JavaScript half (src/js/scheduler.ts),
    which `proxy.callPromising(...)` waits on too before it starts its task:
    one queue, so that everything entering Python does so in the order it
    became ready.

    Safari is excluded: MessageChannel is slow there and messes up the event
    loop (see pyodide/pyodide#4583); ``is_supported()`` is False and the loop
    falls back to ``setTimeout``.

    Nothing is added to any global namespace and nothing is observable from
    the outside.
    """

    _js_is_supported = js_function(
        """
        if (typeof process === "object" && process.versions && process.versions.node) {
            return typeof setImmediate === "function";
        }
        const is_safari =
            typeof navigator === "object" &&
            typeof navigator.userAgent === "string" &&
            navigator.userAgent.indexOf("Chrome") === -1 &&
            navigator.userAgent.indexOf("Safari") > -1;
        return !is_safari && typeof MessageChannel === "function";
        """
    )
    # `schedule`: scheduleCallback of src/js/scheduler.ts
    _js_make_poster = js_function(
        "schedule",
        "on_message",
        """
        const run = () => { on_message(); };
        return () => schedule(run);
        """,
    )

    @classmethod
    def is_supported(cls) -> bool:
        return bool(cls._js_is_supported())

    def __init__(self):
        self._queue = collections.deque()
        # What JavaScript calls for each message: `_run_next`. A lasting proxy
        # (create_proxy) that is never destroyed: the queue lives as long as
        # its loop, ie forever.
        self._js_on_message = create_proxy(self._run_next)
        if jspi_enabled():
            # With JSPI the callback is entered through a promising call, so
            # that the task step it runs may suspend (pyjs.run_sync). Not
            # `proxy.callPromising()`: that one waits for a step of the event
            # loop first, and this callback already is one.
            self._js_on_message = _module._call_promising_now.bind(None, self._js_on_message)
        self._post = self._js_make_poster(_module._schedule_callback, self._js_on_message)

    def push(self, fn: Callable[[], None]) -> None:
        self._queue.append(fn)
        self._post()

    def _run_next(self) -> None:
        self._queue.popleft()()


# Makes the JavaScript function given to `setTimeout` for `call_later`.
# `f` is the PyProxy of a Python callable without arguments. The function calls
# it once and destroys the proxy afterwards (so the callable can be freed).
# `call_promising`: with JSPI, the promising call that enters Python at once
# (callPromisingNow of src/js/pyproxy.ts; the timer already is a step of the
# event loop), so that the callback may suspend (pyjs.run_sync). Such a call
# returns a promise, so errors arrive as rejection. Without JSPI: None.
# Nothing is returned and nothing is thrown: a timer has nobody to report to.
_js_once_callback = js_function(
    "f",
    "call_promising",
    """
    return function () {
        if (call_promising) {
            call_promising(f)
                .catch((err) => console.error("error in python callback", err))
                .finally(() => f.destroy());
        } else {
            try {
                f();
            } catch (err) {
                console.error("error in python callback", err);
            } finally {
                f.destroy();
            }
        }
    };
    """,
)


class _TimerHandle(asyncio.TimerHandle):
    """What `WebLoop.call_later` returns: an ``asyncio.TimerHandle`` (with
    ``when()``) that also knows its browser timer, so that ``cancel()`` can
    stop it (`WebLoop._timer_handle_cancelled`)."""

    __slots__ = (
        # the id `setTimeout` returned
        "_js_timer",
        # the proxy of the Python function the timer calls; None once the
        # timer fired or was stopped
        "_js_callback",
    )


class WebLoop(asyncio.AbstractEventLoop):
    """The asyncio event loop of pyjs (adapted from pyodide's).

    Schedules tasks on the browser event loop. Does no lifecycle management and runs
    forever.

    ``run_forever`` cannot block like a normal event loop would: there is one
    thread, so blocking would stall the browser event loop and prevent anything
    from ever happening. ``run_until_complete`` blocks only where the Python
    stack can be suspended (JSPI, `pyjs.can_run_sync`), see there.

    We defer all work to the browser event loop. To ensure that this event loop
    doesn't stall out UI and other browser handling, each callback is scheduled on
    the browser event loop as a task (not as a microtask): ``call_soon`` runs the
    callback as a separate browser task as soon as possible (without the >= 4ms
    clamping of nested ``setTimeout(callback, 0)``), ``call_later`` uses
    ``setTimeout(callback, delay)``.

    See the asyncio event loop methods:
    https://docs.python.org/3/library/asyncio-eventloop.html#asyncio-event-loop
    """

    def __init__(self):
        self._task_factory = None
        self._exception_handler = None
        self._current_handle = None
        self._set_timeout = js.setTimeout
        self._clear_timeout = js.clearTimeout
        # with JSPI the callbacks are entered via a promising call, so that
        # task steps may suspend (pyjs.run_sync)
        self._promising = jspi_enabled()
        self._macrotask_queue = _MacrotaskQueue() if _MacrotaskQueue.is_supported() else None
        # the thread this loop belongs to (call_soon_threadsafe), and the
        # threads of run_in_executor (created when first needed)
        self._thread = pyjs_core._thread_id()
        self._executor = None

    def get_debug(self):
        return False

    #
    # Lifecycle methods: We ignore all lifecycle management
    #

    def is_running(self) -> bool:
        """Returns ``True`` if the event loop is running.

        Always returns ``True`` because WebLoop has no lifecycle management.
        """
        return True

    def is_closed(self) -> bool:
        """Returns ``True`` if the event loop was closed.

        Always returns ``False`` because WebLoop has no lifecycle management.
        """
        return False

    def close(self):
        """Close the loop. Does nothing: the loop is the browser's event
        loop, which cannot be stopped. (Code that cleans up after itself,
        like ``asyncio.run`` or a framework creating its own loop, calls
        this; it must not fail.)"""

    async def shutdown_asyncgens(self):
        """Finish the async generators that are still suspended. Nothing to
        do here: the loop never stops, they may still be resumed."""

    async def shutdown_default_executor(self, timeout=None):
        """Shut down the executor of `run_in_executor`. Without threads there
        is none: the functions run right away, see `run_in_executor`. In a
        runtime with threads its threads end when their calls are done (this
        does not wait for them), and the next `run_in_executor` makes a new
        executor."""
        executor, self._executor = self._executor, None
        if executor is not None:
            executor.shutdown(wait=False)

    def _check_closed(self):
        """Used in create_task.

        Would raise an error if ``self.is_closed()``, but we are skipping all lifecycle stuff.
        """
        pass

    def run_forever(self):
        """Run the event loop forever. Does nothing in this implementation.

        We cannot block like a normal event loop would
        because we only have one thread so blocking would stall the browser event loop
        and prevent anything from ever happening.
        """
        pass

    def run_until_complete(self, future):
        """Run until future is done.

        If the argument is a coroutine, it is wrapped in a Task.

        The native event loop `run_until_complete` blocks until evaluation of the
        future is complete and then returns the result of the future.

        With JSPI, where `pyjs.can_run_sync()` is True (e.g. in an asyncio task
        or a `callPromising` call), it does the same: the Python stack is
        suspended (`pyjs.run_sync`) until the future is done, and its result is
        returned (or its exception raised).

        (`asyncio.run` does not work anywhere: it refuses to start while a
        loop is running, and this loop always is.)

        Note that the two cases return different things: the result of the
        future, or the future itself. Code that must work in both asks
        `pyjs.can_run_sync()` first.

        Otherwise it cannot block (one thread: blocking would stall the browser
        event loop), so it only ensures that the future is scheduled and returns
        the future. Then use `future.add_done_callback(do_something_with_result)`
        or:
        ```python
        async def wrapper():
            result = await future
            do_something_with_result(result)
        ```
        """
        if can_run_sync():
            return run_sync(future)
        return asyncio.ensure_future(future)

    #
    # Scheduling methods: use browser.setTimeout to schedule tasks on the browser event loop.
    #

    def call_soon(self, callback: Callable, *args, context: contextvars.Context = None):
        """Arrange for a callback to be called as soon as possible.

        Any positional arguments after the callback will be passed to
        the callback when it is called.

        The callback is run as a separate task on the browser event loop.
        Callbacks are run in the order in which they are registered.
        """
        if self._macrotask_queue is None:
            # fallback for environments without a fast macrotask primitive
            return self.call_later(0, callback, *args, context=context)

        h = asyncio.Handle(callback, args, self, context=context)
        self._macrotask_queue.push(self._make_handle_runner(h))
        return h

    @staticmethod
    def _make_handle_runner(h: asyncio.Handle) -> Callable[[], None]:
        def run_handle():
            if not h.cancelled():
                h._run()

        return run_handle

    def call_soon_threadsafe(
        self, callback: Callable, *args, context: contextvars.Context = None
    ):
        """Like ``call_soon()``, but thread-safe.

        From the loop's own thread this is ``call_soon``. Another thread
        (a runtime with threads) cannot schedule on this thread's browser
        event loop itself: it sends the request over, and ``call_soon`` runs
        here when this thread is back in its event loop.
        """
        if pyjs_core._thread_id() == self._thread:
            return self.call_soon(callback, *args, context=context)
        h = asyncio.Handle(callback, args, self, context=context)
        pyjs_core._call_on_thread(self._thread, lambda: h.cancelled() or self.call_soon(h._run))
        return h

    def call_later(
        self,
        delay: float,
        callback: Callable,
        *args,
        context: contextvars.Context = None,
    ):
        """Arrange for a callback to be called at a given time.

        Return a Handle: an opaque object with a cancel() method that
        can be used to cancel the call.

        The delay can be an int or float, expressed in seconds.  It is
        always relative to the current time.

        Each callback will be called exactly once.  If two callbacks
        are scheduled for exactly the same time, it undefined which
        will be called first.

        Any positional arguments after the callback will be passed to
        the callback when it is called.

        This uses `setTimeout(callback, delay)`
        """
        h = _TimerHandle(self.time() + delay, callback, args, self, context=context)

        def run_handle():
            # (the timer fired: nothing left for cancel() to stop, and the
            # JavaScript function below releases the proxy itself)
            h._js_callback = None
            if not h.cancelled():
                h._run()

        # a JavaScript function for the timer that calls `run_handle` once and
        # then releases it (see _js_once_callback)
        h._js_callback = create_proxy(run_handle)
        once_callback = _js_once_callback(
            h._js_callback, _module._call_promising_now if self._promising else None
        )
        # The delay in milliseconds, within what setTimeout can do:
        #   - a time in the past means "as soon as possible", as in asyncio
        #   - setTimeout keeps the delay as 32 bit integer: a larger value
        #     overflows and the timer fires immediately. So very long delays
        #     (asyncio.sleep(1e9)) are cut to the maximum, about 24.8 days.
        milliseconds = min(max(delay, 0) * 1000, 2**31 - 1)
        h._js_timer = self._set_timeout(once_callback, milliseconds)
        return h

    def _timer_handle_cancelled(self, handle):
        """Called by ``handle.cancel()`` of a `call_later` handle: stop the
        browser timer and release the Python callback now. (Otherwise both
        would stay until the delay is over, which for a long
        ``asyncio.sleep`` that was cancelled can be days.)"""
        proxy = handle._js_callback
        if proxy is not None:
            handle._js_callback = None
            self._clear_timeout(handle._js_timer)
            proxy.destroy()

    def call_at(
        self,
        when: float,
        callback: Callable,
        *args,
        context: contextvars.Context = None,
    ):
        """Like ``call_later()``, but uses an absolute time.

        Absolute time corresponds to the event loop's ``time()`` method.

        This uses ``setTimeout(callback, when - cur_time)``
        """
        cur_time = self.time()
        delay = when - cur_time
        return self.call_later(delay, callback, *args, context=context)

    def run_in_executor(self, executor, func, *args):
        """Arrange for func to be called in the specified executor.

        This is normally supposed to run `func(*args)` in a separate process or
        thread and signal back to our event loop when it is done. It's possible
        to make the executor, but if we actually try to submit any functions to
        it, it will try to create a thread and throw an error. Best we can do is
        to run func(args) in this thread and stick the result into a future.

        In a runtime with threads it does run in a thread (of `executor`, or
        of a pool of this loop), and the future is resolved through
        `call_soon_threadsafe`.
        """
        if _THREADS:
            if executor is None:
                if self._executor is None:
                    self._executor = concurrent.futures.ThreadPoolExecutor(
                        max_workers=_executor_threads(), thread_name_prefix="asyncio"
                    )
                executor = self._executor
            return asyncio.wrap_future(executor.submit(func, *args), loop=self)
        fut = self.create_future()
        try:
            fut.set_result(func(*args))
        except BaseException as e:
            fut.set_exception(e)
        return fut

    #
    # The remaining methods are copied directly from BaseEventLoop
    #

    def time(self):
        """Return the time according to the event loop's clock.

        This is a float expressed in seconds since an epoch, but the
        epoch, precision, accuracy and drift are unspecified and may
        differ per event loop.

        Copied from ``BaseEventLoop.time``
        """
        return time.monotonic()

    def create_future(self):
        """Create a Future object attached to the loop.

        Copied from ``BaseEventLoop.create_future``
        """
        return asyncio.futures.Future(loop=self)

    def create_task(self, coro, **kwargs):
        """Schedule a coroutine object.

        Return a task object. The keyword arguments (``name``, ``context``,
        ``eager_start``) go to the task, or to the task factory if one is set.

        Copied from ``BaseEventLoop.create_task``
        """
        self._check_closed()
        if self._task_factory is not None:
            return self._task_factory(self, coro, **kwargs)
        return asyncio.tasks.Task(coro, loop=self, **kwargs)

    def set_task_factory(self, factory):
        """Set a task factory that will be used by loop.create_task().

        If factory is None the default task factory will be set.

        If factory is a callable, it should have a signature matching
        '(loop, coro)', where 'loop' will be a reference to the active
        event loop, 'coro' will be a coroutine object.  The callable
        must return a Future.

        Copied from ``BaseEventLoop.set_task_factory``
        """
        if factory is not None and not callable(factory):
            raise TypeError("task factory must be a callable or None")
        self._task_factory = factory

    def get_task_factory(self):
        """Return a task factory, or None if the default one is in use.

        Copied from ``BaseEventLoop.get_task_factory``
        """
        return self._task_factory

    def get_exception_handler(self):
        """Return an exception handler, or None if the default one is in use."""
        return self._exception_handler

    def set_exception_handler(self, handler):
        """Set handler as the new event loop exception handler.

        If handler is None, the default exception handler will be set.

        If handler is a callable object, it should have a signature matching
        '(loop, context)', where 'loop' will be a reference to the active event
        loop, 'context' will be a dict object (see `call_exception_handler()`
        documentation for details about context).
        """

        if handler is not None and not callable(handler):
            raise TypeError(
                f"A callable object or None is expected, " f"got {handler!r}"
            )
        self._exception_handler = handler

    def default_exception_handler(self, context):
        """Default exception handler.

        This is called when an exception occurs and no exception handler is set,
        and can be called by a custom exception handler that wants to defer to
        the default behavior. This default handler logs the error message and
        other context-dependent information.


        In debug mode, a truncated stack trace is also appended showing where
        the given object (e.g. a handle or future or task) was created, if any.
        The context parameter has the same meaning as in
        `call_exception_handler()`.
        """

        # The first line always says what this is (as in pyodide), followed
        # by asyncio's specific message, e.g. "Task exception was never
        # retrieved".
        message = "Unhandled exception in event loop"
        if context.get("message"):
            message += ": " + context["message"]

        if (
            "source_traceback" not in context
            and self._current_handle is not None
            and self._current_handle._source_traceback
        ):
            context["handle_traceback"] = self._current_handle._source_traceback

        log_lines = [message]
        for key in sorted(context):
            if key in {"message", "exception"}:
                continue
            value = context[key]
            if key == "source_traceback":
                tb = "".join(traceback.format_list(value))
                value = "Object created at (most recent call last):\n"
                value += tb.rstrip()
            elif key == "handle_traceback":
                tb = "".join(traceback.format_list(value))
                value = "Handle created at (most recent call last):\n"
                value += tb.rstrip()
            else:
                value = repr(value)
            log_lines.append(f"{key}: {value}")

        # the traceback of the exception, if there is one (what
        # BaseEventLoop does through logging's exc_info)
        exception = context.get("exception")
        if exception is not None:
            log_lines.append("".join(traceback.format_exception(exception)).rstrip())

        print("\n".join(log_lines), file=sys.stderr)

    def call_exception_handler(self, context):
        """Call the current event loop's exception handler.
        The context argument is a dict containing the following keys:

        * `message`: Error message;
        * `exception` (optional): Exception object;
        * `future` (optional): Future instance;
        * `task` (optional): Task instance;
        * `handle` (optional): Handle instance;
        * `protocol` (optional): Protocol instance;
        * `transport` (optional): Transport instance;
        * `socket` (optional): Socket instance;
        * `asyncgen` (optional): Asynchronous generator that caused
                                the exception.
                                
        New keys maybe introduced in the future.
        Note: do not overload this method in an event loop subclass.
        For custom exception handling, use the
        `set_exception_handler()` method.
        """
        if self._exception_handler is None:
            try:
                self.default_exception_handler(context)
            except (SystemExit, KeyboardInterrupt):
                raise
            except BaseException:
                # Second protection layer for unexpected errors
                # in the default implementation, as well as for subclassed
                # event loops with overloaded "default_exception_handler".
                print("Exception in default exception handler", file=sys.stderr)
                traceback.print_exc()
        else:
            try:
                self._exception_handler(self, context)
            except (SystemExit, KeyboardInterrupt):
                raise
            except BaseException as exc:
                # Exception in the user set custom exception handler.
                try:
                    # Let's try default handler.
                    self.default_exception_handler(
                        {
                            "message": "Unhandled error in exception handler",
                            "exception": exc,
                            "context": context,
                        }
                    )
                except (SystemExit, KeyboardInterrupt):
                    raise
                except BaseException:
                    # Guard 'default_exception_handler' in case it is
                    # overloaded.
                    print(
                        "Exception in default exception handler "
                        "while handling an unexpected error "
                        "in custom exception handler",
                        file=sys.stderr,
                    )
                    traceback.print_exc()


class _ThreadLoop(asyncio.BaseEventLoop):
    """The event loop of a Python thread other than the main one.

    Such a thread may block (it is a web worker of its own), so this is a
    normal event loop: `run_forever` / `run_until_complete` / `asyncio.run`
    block until done. It has timers, tasks, futures and
    `call_soon_threadsafe`, but no sockets or pipes (emscripten has no
    socket pair to wake a selector with).

    How it waits when there is nothing to do:

    - where the thread can suspend (JSPI, `pyjs.can_run_sync()` is True in
      the thread): suspended on a JavaScript promise. The event loop of the
      thread's web worker runs meanwhile, so JavaScript promises settle and
      can be awaited: ``await js.fetch(url)`` works in a thread.
    - otherwise: blocked on a `threading.Event`. Nothing can happen in the
      worker then, and a JavaScript promise that is awaited never settles.
    """

    def __init__(self):
        super().__init__()
        self._wakeup = threading.Event()
        # BaseEventLoop waits with `self._selector.select(timeout)`
        self._selector = self
        # for the suspended wait: the loop's thread, its waiter (JavaScript,
        # made when first needed), and whether it is waiting right now
        self._thread = pyjs_core._thread_id()
        self._waiter = None
        self._waiting = False

    def select(self, timeout):
        if timeout != 0 and can_run_sync():
            if self._waiter is None:
                self._waiter = _js_make_waiter()
            self._waiting = True
            try:
                # (set meanwhile by another thread: it wakes us at once)
                if not self._wakeup.is_set():
                    pyjs_core.run_sync(self._waiter.wait(-1 if timeout is None else timeout * 1000))
            finally:
                self._waiting = False
        else:
            self._wakeup.wait(timeout)
        # (a callback added after this makes the next timeout 0: none is lost)
        self._wakeup.clear()
        return ()

    def _process_events(self, event_list):
        pass

    def _write_to_self(self):
        self._wakeup.set()
        if self._waiting:
            if pyjs_core._thread_id() == self._thread:
                self._waiter.wake()
            else:
                try:
                    pyjs_core._call_on_thread(self._thread, self._wake)
                except RuntimeError:
                    pass  # the thread is gone

    def _wake(self):
        if self._waiter is not None:
            self._waiter.wake()

    # While the loop is suspended, callbacks of JavaScript (a promise that
    # settled) run in this thread and schedule things: the loop must wake up
    # for them. (BaseEventLoop does not expect anything to happen in its own
    # thread while it waits.)
    def call_soon(self, callback, *args, context=None):
        handle = super().call_soon(callback, *args, context=context)
        if self._waiting:
            self._write_to_self()
        return handle

    def call_at(self, when, callback, *args, context=None):
        handle = super().call_at(when, callback, *args, context=context)
        if self._waiting:
            self._write_to_self()
        return handle


# What a _ThreadLoop suspends on: `wait(ms)` is a promise that settles after
# `ms` milliseconds (negative: never) or when `wake()` is called.
_js_make_waiter = js_function(
    """
    let resolve = null;
    let timer = null;
    return {
        wait(ms) {
            return new Promise((r) => {
                resolve = r;
                timer = ms >= 0 ? setTimeout(() => this.wake(), ms) : null;
            });
        },
        wake() {
            if (resolve !== null) {
                const r = resolve;
                resolve = null;
                if (timer !== null) {
                    clearTimeout(timer);
                    timer = null;
                }
                r();
            }
        },
    };
    """
)


# Type issue fixed in next release of mypy (0.940)
class WebLoopPolicy(asyncio.DefaultEventLoopPolicy):  # type: ignore[misc, valid-type]
    """
    A simple event loop policy for managing WebLoop based event loops.
    """

    def __init__(self):
        self._default_loop = None
        # the current loop of each thread other than the main one
        self._threads = threading.local()

    def get_event_loop(self):
        """Get the current event loop"""
        if _in_thread():
            loop = getattr(self._threads, "loop", None)
            if loop is None:
                raise RuntimeError(
                    f"There is no current event loop in thread {threading.current_thread().name!r}."
                )
            return loop
        if self._default_loop:
            return self._default_loop
        return self.new_event_loop()

    def new_event_loop(self):
        """Create a new event loop (asyncio.new_event_loop()). It does not
        become the current or the running loop: that only happens for the
        first loop, below, or explicitly with `set_event_loop`.

        What a second loop means here: the browser has exactly one event
        loop, and every WebLoop schedules its callbacks onto it (call_soon:
        the MessageChannel queue, call_later: setTimeout). So plain callbacks
        of a second loop run, interleaved with those of the first.

        But "the running loop" of asyncio stays the first loop (it is set
        once, at import, below), and asyncio only runs a task step whose
        loop is the running loop: a TASK of the second loop fails at its
        first step ("loop ... is not the running loop", reported to the
        loop's exception handler). So: use the running loop
        (asyncio.get_running_loop()) for everything. Code that only creates
        a loop and calls close() on it keeps working.

        In a Python thread other than the main one (a runtime with threads):
        a loop of that thread, which blocks like a normal event loop (see
        _ThreadLoop). `asyncio.run` works there."""
        if _in_thread():
            return _ThreadLoop()
        return WebLoop()  # type: ignore[abstract]

    def set_event_loop(self, loop: asyncio.AbstractEventLoop):
        """Set the current event loop"""
        if _in_thread():
            self._threads.loop = loop
            return
        self._default_loop = loop


asyncio.set_event_loop_policy(WebLoopPolicy())
if "PYJS_DONT_AUTOSTART_EVENT_LOOP" not in os.environ:
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        # The one loop of this interpreter. It is "running" all the time:
        # the browser's event loop drives it, there is no run_forever().
        _loop = WebLoop()
        asyncio.set_event_loop(_loop)
        asyncio._set_running_loop(_loop)
