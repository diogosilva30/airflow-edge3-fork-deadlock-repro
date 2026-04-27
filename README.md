# Edge Worker `_launch_job` Fork Deadlock — Minimal Reproducible Example

**Upstream issue:** [apache/airflow#65942](https://github.com/apache/airflow/issues/65942)  
**Upstream PR:** [apache/airflow#65943](https://github.com/apache/airflow/pull/65943)

## Summary

The Airflow Edge3 provider's `EdgeWorker._launch_job()` uses `multiprocessing.Process` with the default `fork` start method. The edge worker main process runs **22+ threads** at runtime (asyncio event loop, `ThreadPoolExecutor`, `httpx`/`httpcore` connection pools, API server HTTP clients).

`os.fork()` copies the entire address space — including **locked import locks** held by the other 21 threads. Since only the forking thread survives in the child, those locks are **never released**. Any subsequent `import` in the child that needs one of those locks **deadlocks permanently**.

Python 3.12 emits a deprecation warning:
```
DeprecationWarning: This process (pid=XXXXX) is multi-threaded,
use of fork() may lead to deadlocks in the child.
```

## Two Failure Modes

### 1. Full Deadlock (most common)
The child process hangs forever on an `import` statement. No error output. The task is eventually marked as a zombie/failed after the scheduler threshold (default 180s).

### 2. Corrupted Import State (non-deadlock variant)
The child doesn't hang but has corrupted `sys.modules` / import machinery state, causing `ModuleNotFoundError` cascades for all plugin and DAG imports.

## Quick Start

### Using Docker (recommended)

```bash
docker build -t fork-deadlock-repro .
docker run --rm fork-deadlock-repro
```

### Using local Python 3.12+ (Linux only)

```bash
python3 reproduce_deadlock.py
```

> **Note:** `fork()` deadlocks are a Linux phenomenon. macOS defaults to `spawn` for `multiprocessing` in Python 3.8+ and restricts `fork()` further in recent versions.

## What the Scripts Do

### `reproduce_deadlock.py`

Simulates the edge worker's threading profile:
1. Spawns 20 background threads that continuously import stdlib modules (simulating the edge worker's 22 threads doing HTTP, asyncio, etc.)
2. Forks 10 child processes using `multiprocessing.Process` with `fork` start method
3. Each child attempts to import `airflow.sdk.execution_time.supervisor` (or falls back to stdlib imports if Airflow is not installed)
4. A 3-second `SIGALRM` timeout detects deadlocked children

**Expected output (broken — current behavior):**
```
[parent] Active threads before forking: 21
[parent] Starting fork attempt 1/10...
[child 1] DEADLOCKED — killed by SIGALRM after 3s
[child 2] DEADLOCKED — killed by SIGALRM after 3s
...
Result: fork 1/10 succeeded (9 deadlocked)
```

### `reproduce_no_deadlock_subprocess.py`

Demonstrates the fix — using `subprocess.Popen` instead of `fork()`:
1. Same 20 background threads doing continuous imports
2. Launches 10 child processes using `subprocess.Popen` (fresh Python interpreter)
3. Each child imports the same modules successfully

**Expected output (fixed behavior):**
```
[parent] Active threads before launching: 21
Result: subprocess 10/10 succeeded (0 failed)
```

## Root Cause in Airflow Code

```python
# providers/edge3/src/airflow/providers/edge3/cli/worker.py
def _launch_job(self, workload: ExecuteTask) -> tuple[Process, Queue[Exception]]:
    results_queue: Queue[Exception] = Queue()
    process = Process(
        target=self._run_job_via_supervisor,
        kwargs={"workload": workload, "results_queue": results_queue},
    )
    process.start()   # ← os.fork() here, copies 22 threads' lock state
    return process, results_queue
```

## Why Other Start Methods Don't Work

- **`forkserver`/`spawn`**: Require the target function and arguments to be picklable. `_run_job_via_supervisor` is a bound method on `EdgeWorker` which carries unpicklable state (HTTP clients, running-job dicts, `multiprocessing.Queue`).
- **`AIRFLOW__CORE__EXECUTE_TASKS_NEW_PYTHON_INTERPRETER`**: Only read by the Celery executor path. The edge3 provider never consults it.

## Fix

Replace `multiprocessing.Process(target=...)` with `subprocess.Popen` launching a fresh Python interpreter via the existing `airflow.sdk.execution_time.execute_workload` CLI entrypoint. The `ExecuteTask` workload is already a Pydantic model with `model_dump_json()` — the same serialization path used by the ECS executor.

See [PR #65943](https://github.com/apache/airflow/pull/65943) for the complete fix.

## Environment

- Python 3.12+ (deadlock confirmed on 3.12.13)
- Linux (Debian-based container)
- `apache-airflow-providers-edge3` (latest)
- Kubernetes v1.30 (RKE2)

## License

MIT
