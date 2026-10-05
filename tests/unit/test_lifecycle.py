import os
import signal
import sys

import pytest

from pipeline.common.lifecycle import install_stop_handlers


@pytest.mark.skipif(
    sys.platform == "win32", reason="SIGTERM an sich selbst nur unter Unix"
)
@pytest.mark.parametrize("sig", [signal.SIGTERM, signal.SIGINT])
def test_signal_setzt_stopp(sig):
    previous = {s: signal.getsignal(s) for s in (signal.SIGTERM, signal.SIGINT)}
    try:
        stop = install_stop_handlers()
        assert not stop.is_set()
        os.kill(os.getpid(), sig)
        assert stop.wait(1)
    finally:
        for s, handler in previous.items():
            signal.signal(s, handler)
