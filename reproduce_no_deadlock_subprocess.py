#!/usr/bin/env python3
"""Demonstrates the fix for apache/airflow#65942.

Instead of fork(), use subprocess.Popen to launch a fresh Python interpreter.
This avoids inheriting locked import locks from the parent's threads.

Usage:
    python3 reproduce_no_deadlock_subprocess.py

Expected result: 10/10 succeed — no deadlocks.
"""

import importlib
import os
import subprocess
import sys
import textwrap
import threading
import time

NUM_BACKGROUND_THREADS = 20
NUM_SUBPROCESS_ATTEMPTS = 10
CHILD_TIMEOUT_SECONDS = 5


def background_import_loop(stop_event: threading.Event) -> None:
    """Simulate edge worker background threads that hold import locks."""
    while not stop_event.is_set():
        importlib.import_module("json")
        importlib.import_module("email.mime.text")
        importlib.import_module("http.client")
        importlib.import_module("xml.etree.ElementTree")
        importlib.import_module("urllib.parse")
        importlib.import_module("logging.handlers")
        time.sleep(0.001)


def launch_child_subprocess(attempt: int) -> bool:
    """Launch a child via subprocess.Popen (fresh interpreter, no inherited locks)."""
    child_code = textwrap.dedent("""\
        import sys
        try:
            from airflow.sdk.execution_time.supervisor import supervise
        except ImportError:
            import asyncio
            import concurrent.futures
            import email.mime.multipart
            import http.server
            import multiprocessing.pool
            import xml.dom.minidom
        print("child_ok")
        sys.exit(0)
    """)

    try:
        result = subprocess.run(
            [sys.executable, "-c", child_code],
            capture_output=True,
            text=True,
            timeout=CHILD_TIMEOUT_SECONDS,
        )
        if result.returncode == 0 and "child_ok" in result.stdout:
            print(f"  [child {attempt}] OK — imports succeeded")
            return True
        else:
            print(f"  [child {attempt}] FAILED — returncode={result.returncode}")
            if result.stderr:
                print(f"    stderr: {result.stderr.strip()[:200]}")
            return False
    except subprocess.TimeoutExpired:
        print(f"  [child {attempt}] TIMEOUT after {CHILD_TIMEOUT_SECONDS}s")
        return False


def main() -> None:
    print(f"Python {sys.version}")
    print(f"PID: {os.getpid()}")
    print()

    # Start background threads (same as the deadlock script)
    stop_event = threading.Event()
    threads = []
    for i in range(NUM_BACKGROUND_THREADS):
        t = threading.Thread(target=background_import_loop, args=(stop_event,), daemon=True)
        t.start()
        threads.append(t)

    time.sleep(0.5)

    print(f"[parent] Active threads before launching: {threading.active_count()}")
    print(f"[parent] Launching {NUM_SUBPROCESS_ATTEMPTS} child subprocesses...")
    print()

    successes = 0
    for i in range(1, NUM_SUBPROCESS_ATTEMPTS + 1):
        print(f"[parent] Subprocess attempt {i}/{NUM_SUBPROCESS_ATTEMPTS}...")
        if launch_child_subprocess(i):
            successes += 1

    stop_event.set()
    print()
    print(f"Result: subprocess {successes}/{NUM_SUBPROCESS_ATTEMPTS} succeeded "
          f"({NUM_SUBPROCESS_ATTEMPTS - successes} failed)")
    print()

    if successes == NUM_SUBPROCESS_ATTEMPTS:
        print("FIX CONFIRMED: subprocess.Popen avoids the fork() deadlock.")
        print("See: https://github.com/apache/airflow/pull/65943")
        sys.exit(0)
    else:
        print("Some subprocesses failed (unexpected).")
        sys.exit(1)


if __name__ == "__main__":
    main()
