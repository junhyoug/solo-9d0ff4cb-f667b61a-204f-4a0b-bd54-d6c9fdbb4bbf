"""Slow stack-capture wrapper used only by the end-to-end checks.

It sleeps for the number of seconds stored in --delay-file, then execs the real
py-spy so the reported stack is genuine.  A large delay simulates a capture that
hangs past the collection deadline.
"""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
import time


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--pid", type=int, required=True)
    parser.add_argument("--delay-file", required=True)
    parser.add_argument("--py-spy", required=True)
    args = parser.parse_args()

    delay = 0.0
    try:
        with open(args.delay_file, encoding="utf-8") as handle:
            raw = handle.read().strip()
        delay = float(raw) if raw else 0.0
    except FileNotFoundError:
        delay = 0.0
    if delay > 0:
        time.sleep(delay)
    return subprocess.run(
        [args.py_spy, "dump", "--pid", str(args.pid)],
        stdin=subprocess.DEVNULL,
    ).returncode


if __name__ == "__main__":
    sys.exit(main())
