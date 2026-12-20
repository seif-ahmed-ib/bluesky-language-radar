"""Supervise one relay and close its NiFi intake even on repeated interruption."""

from contextlib import contextmanager
import os
import signal
import subprocess


class Interrupted(Exception):
    pass


@contextmanager
def stop_signals():
    """Latch the signal. A second Ctrl+C must not interrupt cleanup."""
    requested = False

    def request_stop(*_):
        nonlocal requested
        requested = True

    def check():
        if requested:
            raise Interrupted("Stop requested")

    signals = (signal.SIGINT, signal.SIGTERM, signal.SIGHUP)
    previous = {sig: signal.signal(sig, request_stop) for sig in signals}
    try:
        yield check
    finally:
        for sig, handler in previous.items():
            signal.signal(sig, handler)


def stop_relay(relay):
    if relay is None or relay.poll() is not None:
        return
    try:
        os.killpg(relay.pid, signal.SIGTERM)
        relay.wait(timeout=3)
    except ProcessLookupError:
        relay.wait(timeout=3)
    except subprocess.TimeoutExpired:
        os.killpg(relay.pid, signal.SIGKILL)
        relay.wait(timeout=3)


def close_intake(*actions):
    """Try every closure action. Keep queues and report each unsuccessful step."""
    failed = []
    for name, action in actions:
        try:
            action()
        except Exception as error:
            failed.append(name)
            print(f"STOP cleanup {name} ({type(error).__name__}); preserve evidence.", flush=True)
    return failed
