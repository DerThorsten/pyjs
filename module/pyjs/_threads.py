"""JavaScript helpers in a runtime with threads.

pyjs keeps small JavaScript functions in module level variables
(``_new_array = js.Function("return [];")``). In a runtime with threads each
Python thread has JavaScript objects of its own (it is a web worker), and a
proxy only works in the thread that made it. `per_thread` gives such a helper
once per thread.
"""

import sys
import threading

import pyjs_core

# a runtime with threads (python built with pthreads)
THREADS = bool(getattr(getattr(sys, "_emscripten_info", None), "pthreads", False))


class _PerThread:
    """Calls / attribute access go to the object `make()` returned in the
    calling thread."""

    __slots__ = ("_make", "_local")

    def __init__(self, make):
        self._make = make
        self._local = threading.local()

    def _get(self):
        try:
            return self._local.value
        except AttributeError:
            value = self._local.value = self._make()
            return value

    def __call__(self, *args, **kwargs):
        return self._get()(*args, **kwargs)

    def __getattr__(self, name):
        return getattr(self._get(), name)


def per_thread(make):
    """The JavaScript helper `make()` creates: without threads the object
    itself (made now), with threads a stand-in that makes it in each thread
    that uses it. The stand-in can be called and its attributes read; to pass
    the JavaScript object itself on (as an argument), use `here`."""
    return _PerThread(make) if THREADS else make()


def js_function(*args):
    """the JavaScript function ``new Function(*args)`` (parameter names,
    then the body) as `per_thread` helper"""
    return per_thread(lambda: pyjs_core.global_this().Function(*args))


def here(helper):
    """the JavaScript object of a `per_thread` helper in the calling thread"""
    return helper._get() if type(helper) is _PerThread else helper
