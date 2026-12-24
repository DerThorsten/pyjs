"""A runtime built without threads (the default build): the counterpart of
tests/test_threads.py, skipped in a runtime with threads."""

import sys
import threading

import pytest

import pyjs
import pyjs_core
from pyjs import _threads

pytestmark = pytest.mark.skipif(_threads.THREADS, reason="a runtime built with threads")


def test_runtime_has_no_threads():
    assert not getattr(sys._emscripten_info, "pthreads", False)
    assert pyjs_core._thread_id() == 0
    assert pyjs_core._module._thread_workers() is None


def test_starting_a_thread_raises():
    thread = threading.Thread(target=lambda: None)
    with pytest.raises(RuntimeError, match="can't start new thread"):
        thread.start()


def test_per_thread_helpers_are_plain_objects():
    """without threads `per_thread` costs nothing: the helper is the
    JavaScript object itself"""
    helper = _threads.js_function("x", "return x + 1;")
    assert isinstance(helper, pyjs.JSProxy)
    assert _threads.here(helper) is helper
    assert helper(1) == 2
