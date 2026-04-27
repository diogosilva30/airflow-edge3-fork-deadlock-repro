#!/usr/bin/env python3
"""Minimal reproduction of apache/airflow#65942.

Edge worker _launch_job() deadlocks on Python 3.12 because fork() in a
multi-threaded process inherits locked import locks from other threads.

This script simulates the edge worker's threading profile (20 threads doing
continuous imports) and then forks child processes that attempt to import
modules — demonstrating the deadlock.

Usage:
    python3 reproduce_deadlock.py

Expected result on Linux/Python 3.12+:
    ~0-2 out of 10 forks succeed; the rest deadlock and are killed by SIGALRM.
"""

import multiprocessing
import os
import signal
import sys
import threading
import time

NUM_BACKGROUND_THREADS = 20
NUM_FORK_ATTEMPTS = 10
CHILD_TIMEOUT_SECONDS = 3


def background_import_loop(stop_event: threading.Event) -> None:
    """Simulate edge worker background threads that hold import locks.

    The real edge worker has ~22 threads: asyncio event loop,
    ThreadPoolExecutor workers, httpx/httpcore connection pool threads,
    API server HTTP client threads, etc. Many of these trigger imports
    or hold import-related locks.
    """
    import importlib

    while not stop_event.is_set():
        # These imports acquire _module_locks in importlib._bootstrap
        importlib.import_module("json")
        importlib.import_module("email.mime.text")
        importlib.import_module("http.client")
        importlib.import_module("xml.etree.ElementTree")
        importlib.import_module("urllib.parse")
        importlib.import_module("logging.handlers")
        time.sleep(0.001)


def child_work() -> None:
    """Work that the forked child process attempts to do.

    In the real edge worker, this is:
        from airflow.sdk.execution_time.supervisor import supervise
    followed by executing the task.

    We try the real import first, falling back to heavy stdlib imports
    that also exercise the import lock machinery.
    """
    try:
        from airflow.sdk.execution_time.supervisor import supervise  # noqa: F401
    except ImportError:
        # Airflow not installed — use stdlib imports that also deadlock
        import asyncio  # noqa: F401
        import concurrent.futures  # noqa: F401
        import email.mime.multipart  # noqa: F401
        import http.server  # noqa: F401
        import multiprocessing.pool  # noqa: F401
        import xml.dom.minidom  # noqa: F401


def fork_child_with_timeout(attempt: int) -> bool:
    """Fork a child process and detect deadlock via SIGALRM timeout.

    Returns True if the child completed successfully, False if it deadlocked.
    """
    read_fd, write_fd = os.pipe()
    pid = os.fork()

    if pid == 0:
        # --- Child process ---
        os.close(read_fd)
        signal.alarm(CHILD_TIMEOUT_SECONDS)  # Kill ourselves if we deadlock

        def alarm_handler(signum, frame):
            os.write(write_fd, b"0")
            os._exit(1)

        signal.signal(signal.SIGALRM, alarm_handler)

        try:
            child_work()
            os.write(write_fd, b"1")
        except Exception:
            os.write(write_fd, b"0")
        os._exit(0)
    else:
        # --- Parent process ---
        os.close(write_fd)
        result = os.read(read_fd, 1)
        os.close(read_fd)
        _, status = os.waitpid(pid, 0)

        if result == b"1":
            print(f"  [child {attempt}] OK — imports succeeded")
            return True
        elif result == b"0":
            print(f"  [child {attempt}] DEADLOCKED — killed by SIGALRM after {CHILD_TIMEOUT_SECONDS}s")
            return False
        else:
            print(f"  [child {attempt}] FAILED — no response (exit status: {status})")
            return False


def main() -> None:
    if sys.platform == "darwin":
        print("WARNING: macOS restricts fork() — deadlocks may not reproduce.")
        print("         Run this on Linux (or in a Docker container) for reliable reproduction.")
        print()

    print(f"Python {sys.version}")
    print(f"multiprocessing start method: {multiprocessing.get_start_method()}")
    print(f"PID: {os.getpid()}")
    print()

    # Start background threads that simulate edge worker's thread profile
    stop_event = threading.Event()
    threads = []
    for i in range(NUM_BACKGROUND_THREADS):
        t = threading.Thread(target=background_import_loop, args=(stop_event,), daemon=True)
        t.start()
        threads.append(t)

    # Let threads warm up and start acquiring import locks
    time.sleep(0.5)

    print(f"[parent] Active threads before forking: {threading.active_count()}")
    print(f"[parent] Attempting {NUM_FORK_ATTEMPTS} forks with child timeout of {CHILD_TIMEOUT_SECONDS}s...")
    print()

    successes = 0
    for i in range(1, NUM_FORK_ATTEMPTS + 1):
        print(f"[parent] Fork attempt {i}/{NUM_FORK_ATTEMPTS}...")
        if fork_child_with_timeout(i):
            successes += 1

    stop_event.set()
    print()
    print(f"Result: fork {successes}/{NUM_FORK_ATTEMPTS} succeeded "
          f"({NUM_FORK_ATTEMPTS - successes} deadlocked)")
    print()

    if successes < NUM_FORK_ATTEMPTS:
        print("BUG CONFIRMED: fork() from multi-threaded process causes deadlocks.")
        print("See: https://github.com/apache/airflow/issues/65942")
        sys.exit(1)
    else:
        print("All forks succeeded (deadlock did not reproduce this run).")
        sys.exit(0)


if __name__ == "__main__":
    main()
