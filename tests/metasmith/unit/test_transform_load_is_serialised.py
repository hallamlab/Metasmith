from __future__ import annotations

import sys
import threading
from importlib import reload
from pathlib import Path

import pytest

from metasmith.models.libraries import TransformInstanceLibrary, transforms

pytestmark = pytest.mark.fast

EXAMPLES = Path(__file__).resolve().parents[3] / "src" / "metasmith" / "examples"


def _load_all():
    lib = TransformInstanceLibrary.Load(EXAMPLES)
    for _ in range(3):
        for key, _dtype_name, _dtype in lib.Iterate():
            lib.GetTransform(key, reload=True)


def test_concurrent_loads_do_not_grow_sys_path():
    before = list(sys.path)
    _load_all()
    assert sys.path == before
    errors: list[BaseException] = []

    def work():
        try:
            _load_all()
        except BaseException as e:
            errors.append(e)

    threads = [threading.Thread(target=work) for _ in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert not errors, errors
    assert sys.path == before


def test_a_load_hides_no_path_entry_from_a_thread_reading_it(monkeypatch):
    # importlib and importlib.metadata walk sys.path in other threads while a load runs.
    lib = TransformInstanceLibrary.Load(EXAMPLES)
    key = next(k for k, _name, _dtype in lib.Iterate())
    before = list(sys.path)
    walks = []

    def start_a_walk(module):
        walk = iter(sys.path)
        walks.append((walk, [next(walk)]))
        return reload(module)

    monkeypatch.setattr(transforms, "reload", start_a_walk)
    lib.GetTransform(key, reload=True)
    (walk, seen), = walks
    assert [*seen, *walk][1:] == before
