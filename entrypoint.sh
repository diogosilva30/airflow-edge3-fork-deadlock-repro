#!/bin/bash
set -e

echo "========================================"
echo " Reproducing apache/airflow#65942"
echo " Fork deadlock in multi-threaded process"
echo "========================================"
echo

echo "--- Test 1: fork() deadlock (BROKEN behavior) ---"
echo
python3 reproduce_deadlock.py || true

echo
echo "--- Test 2: subprocess.Popen (FIXED behavior) ---"
echo
python3 reproduce_no_deadlock_subprocess.py
