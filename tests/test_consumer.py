"""process_one semantics, with a fake engine (no database needed)."""

from contextlib import contextmanager

import pytest

import jarvis.mq.consumer as consumer
from jarvis.signals import Signal


class FakeEngine:
    def __init__(self):
        self.offsets = {}
        self.failures = []
        self.commits = 0

    @contextmanager
    def begin(self):
        staged = {"offsets": dict(self.offsets), "failures": list(self.failures)}
        yield staged
        self.offsets, self.failures = staged["offsets"], staged["failures"]
        self.commits += 1


@pytest.fixture(autouse=True)
def patch_state(monkeypatch):
    monkeypatch.setattr(consumer, "load_offset", lambda c, k, s: c["offsets"].get((k, s)))
    monkeypatch.setattr(
        consumer, "save_offset", lambda c, k, s, o: c["offsets"].__setitem__((k, s), o)
    )
    monkeypatch.setattr(consumer, "record_failure", lambda c, **kw: c["failures"].append(kw))


def run(eng, offset, body, handler, attempts=3):
    return consumer.process_one(
        eng,
        consumer="c",
        stream="s",
        offset=offset,
        body=body,
        handler=handler,
        max_attempts=attempts,
        sleep=lambda _: None,
    )


BODY = Signal(source="gmail", reason="reconcile").model_dump_json().encode()


def test_success_commits_offset():
    eng, calls = FakeEngine(), []
    assert run(eng, 5, BODY, lambda c, s: calls.append(s))
    assert eng.offsets[("c", "s")] == 5 and len(calls) == 1


def test_already_processed_offset_is_skipped():
    eng, calls = FakeEngine(), []
    eng.offsets[("c", "s")] = 9
    assert run(eng, 7, BODY, lambda c, s: calls.append(s))
    assert calls == []


def test_handler_failure_rolls_back_then_parks():
    eng = FakeEngine()

    def boom(conn, sig):
        conn["offsets"][("c", "s")] = 999  # partial write must not survive
        raise RuntimeError("google 500")

    assert run(eng, 3, BODY, boom) is False
    assert eng.offsets[("c", "s")] == 3
    (f,) = eng.failures
    assert f["error_type"] == "RuntimeError" and f["attempts"] == 3


def test_retry_then_success():
    eng, n = FakeEngine(), {"i": 0}

    def flaky(conn, sig):
        n["i"] += 1
        if n["i"] < 2:
            raise TimeoutError

    assert run(eng, 1, BODY, flaky) and eng.failures == []


def test_invalid_body_parked_without_content():
    eng = FakeEngine()
    assert (
        run(eng, 2, b'{"source":"gmail","reason":"push","body":"secret mail"}', lambda c, s: None)
        is False
    )
    (f,) = eng.failures
    assert f["signal"] is None and f["error_type"] == "InvalidSignal"
