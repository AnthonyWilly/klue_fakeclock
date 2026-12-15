import signal

import pytest


@pytest.fixture(autouse=True)
def restore_terminal_signals():
    """The usage process ignores Ctrl-C and hangups; tests run it in this process."""
    previous = {signum: signal.getsignal(signum) for signum in (signal.SIGINT, signal.SIGHUP)}
    yield
    for signum, handler in previous.items():
        signal.signal(signum, handler)
