import queue
import threading
import time

from pipeline.ingest_mqtt.batching import collect_batch, take_all


def filled(n: int) -> queue.Queue[int]:
    q: queue.Queue[int] = queue.Queue()
    for i in range(n):
        q.put(i)
    return q


def test_rueckstau_ergibt_volle_batches():
    # Regression aus dem ersten Prototyp: Bei Rückstau darf nicht jede Nachricht ihren
    # eigenen Batch bekommen.
    q = filled(5000)
    sizes = []
    while batch := collect_batch(q, max_batch=1000, max_delay_s=0.01, poll_s=0.01):
        sizes.append(len(batch))
    assert sizes == [1000] * 5


def test_reihenfolge_bleibt():
    q = filled(10)
    assert collect_batch(q, max_batch=100, max_delay_s=0.01) == list(range(10))


def test_frist_ab_der_ersten_nachricht():
    q = filled(1)
    start = time.monotonic()
    batch = collect_batch(q, max_batch=100, max_delay_s=0.1)
    elapsed = time.monotonic() - start
    assert batch == [0]
    assert 0.08 <= elapsed < 0.5


def test_nachzuegler_innerhalb_der_frist_kommen_mit():
    q = filled(1)
    timer = threading.Timer(0.05, q.put, args=(1,))
    timer.start()
    try:
        assert collect_batch(q, max_batch=100, max_delay_s=0.5) == [0, 1]
    finally:
        timer.cancel()


def test_leere_queue():
    q: queue.Queue[int] = queue.Queue()
    assert collect_batch(q, max_batch=10, max_delay_s=1, poll_s=0.01) == []


def test_kein_warten_nach_stopp():
    q = filled(3)
    stop = threading.Event()
    stop.set()
    start = time.monotonic()
    assert collect_batch(q, max_batch=100, max_delay_s=5, stop=stop) == [0, 1, 2]
    assert time.monotonic() - start < 0.5


def test_take_all():
    q = filled(5)
    assert take_all(q, 3) == [0, 1, 2]
    assert take_all(q, 3) == [3, 4]
    assert take_all(q, 3) == []
