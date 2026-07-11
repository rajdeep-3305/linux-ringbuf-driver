#!/usr/bin/env python3
# SPDX-License-Identifier: GPL-2.0
"""Turn benchmark.sh logs into a markdown results document.

benchmark.sh stores everything it prints in its log (bench-output.txt by
default), including a self-describing header (date, kernel, CPU) and the harness
output.  This script extracts the interesting numbers and renders
docs/RESULTS.md.

    ./benchmark.sh --bench-secs 5              # produces bench-output.txt
    python3 tools/bench_report.py              # prints the markdown
    python3 tools/bench_report.py --write

Every bench-output*.txt in the project directory is used, so runs kept with
--log are picked up automatically and rendered as a repeatability table, which
shows how much the numbers move between runs:

    ./benchmark.sh --log bench-output-1.txt
    ./benchmark.sh --bench-secs 5 --log bench-output-2.txt
    python3 tools/bench_report.py --write
"""

import argparse
import glob
import os
import re
import sys
from datetime import datetime, timezone

DEFAULT_INPUTS = ["bench-output*.txt"]
DEFAULT_OUTPUT = os.path.join("docs", "RESULTS.md")

# (label, regex) - order defines the table order
ENVIRONMENT = [
    ("Run date (UTC)", r"^date:\s+(\S+)"),
    ("Kernel", r"^kernel:\s+(\S+)"),
    ("CPUs", r"^cpus:\s+(\d+)"),
    ("CPU", r"^cpu:\s+(.+)$"),
    ("Commit", r"^commit:\s+(\S+)"),
    ("Harness args", r"^args:\s+(.+)$"),
    ("Channel capacity", r"capacity:\s+(\d+) bytes, watermark:\s+(\d+)%"),
]

INTEGRITY = [
    ("Records verified (sequence checked)",
     r"records verified \(sequence checked\) : (\d+)"),
    ("Integrity violations", r"integrity violations\s+: (\d+)"),
    ("Failed writes", r"failed writes\s+: (\d+)"),
    ("Assertions", r"assertions\s+: (.+)$"),
    ("Watchdog", r"watchdog\s+: (.+)$"),
    ("Result", r"result\s+: (\S+)"),
]

PERFORMANCE = [
    ("Window (wall clock)", r"wall time\s+: (.+)$"),
    ("Records written", r"records written\s+: (\d+)"),
    ("Bytes delivered", r"bytes delivered\s+: (\d+)"),
    ("Write throughput", r"write throughput\s+: (.+)$"),
    ("Read throughput", r"read throughput\s+: (.+)$"),
    ("CPU time", r"CPU time\s+: (.+)$"),
    ("Bytes per CPU-second", r"bytes per CPU-s\s+: (.+)$"),
    ("Write syscalls", r"write syscalls\s+: (.+)$"),
]

EPOLL = [
    ("Records streamed", r"epoll wakeups while streaming (\d+) records"),
    ("EPOLLIN wakeups", r"epoll wakeups while streaming \d+ records: (\d+)"),
]

# One column per run, used by the repeatability table
RUN = [
    ("Window (s)", r"wall time\s+: ([0-9.]+) s"),
    ("Records", r"records written\s+: (\d+)"),
    ("Write MiB/s", r"write throughput\s+: ([0-9.]+) MiB/s"),
    ("CPU s", r"CPU time\s+: ([0-9.]+) s"),
    ("CPU %", r"CPU time\s+: [0-9.]+ s \((\d+)% of wall\)"),
    ("Violations", r"integrity violations\s+: (\d+)"),
    ("Result", r"result\s+: (\S+)"),
]


def search(pattern, text, group=1, default="not reported"):
    match = re.search(pattern, text, re.MULTILINE)
    if not match:
        return default
    return match.group(group).strip()


def table(rows):
    out = ["| Metric | Value |", "|---|---|"]
    out += ["| {} | {} |".format(name, value) for name, value in rows]
    return "\n".join(out)


def runs_table(runs):
    """One row per run: the same check on repeated runs of the same code."""
    out = ["| Run | " + " | ".join(name for name, _ in RUN) + " |",
           "|---" * (len(RUN) + 1) + "|"]
    for index, (_, text) in enumerate(runs, 1):
        cells = [search(pattern, text) for _, pattern in RUN]
        out.append("| {} | {} |".format(index, " | ".join(cells)))
    return "\n".join(out)


def throughput_spread(runs):
    """Worst case spread across runs, so a single number is not read as a constant."""
    environment_patterns = [pattern for _, pattern in ENVIRONMENT[1:]]
    signatures = {
        tuple(search(pattern, text, default=None) for pattern in environment_patterns)
        for _, text in runs
    }
    if len(signatures) > 1:
        return ("\nRepeatability spread was not calculated because the logs do not "
                "describe the same kernel, CPU, commit, harness arguments and "
                "channel capacity.\n")

    windows = []
    for _, text in runs:
        value = search(r"wall time\s+: ([0-9.]+) s", text, default=None)
        if value:
            windows.append(float(value))
    if len(windows) == len(runs) and windows and max(windows) > 0 and \
            (max(windows) - min(windows)) > 0.10 * max(windows):
        return ("\nRepeatability spread was not calculated because the runs used "
                "different benchmark windows ({}). Use the same --bench-secs for "
                "every run.\n".format(
                    ", ".join("{:.3f} s".format(window) for window in windows)))

    values = []
    for _, text in runs:
        value = search(r"write throughput\s+: ([0-9.]+) MiB/s", text, default=None)
        if value:
            values.append(float(value))

    if len(values) < 2:
        return ""

    low, high = min(values), max(values)
    mean = sum(values) / len(values)
    return ("\nRepeated on the same machine, kernel and build: {:.1f} to {:.1f} "
            "MiB/s (mean {:.1f}, run-to-run spread {:.1f}%). The spread is the "
            "number to quote, not the best run; both are useful mainly for "
            "before/after comparisons.\n".format(
                low, high, mean, (high - low) / mean * 100))


def render(runs):
    """Render the document.  runs is a list of (name, text), first one is detailed."""
    text = runs[0][1]
    sources = [name for name, _ in runs]

    capacity = search(ENVIRONMENT[6][1], text)
    watermark = search(ENVIRONMENT[6][1], text, 2)

    env_rows = [
        (ENVIRONMENT[0][0], search(ENVIRONMENT[0][1], text)),
        (ENVIRONMENT[1][0], search(ENVIRONMENT[1][1], text)),
        (ENVIRONMENT[2][0], search(ENVIRONMENT[2][1], text)),
        (ENVIRONMENT[3][0], search(ENVIRONMENT[3][1], text)),
        (ENVIRONMENT[4][0], search(ENVIRONMENT[4][1], text)),
        (ENVIRONMENT[5][0], search(ENVIRONMENT[5][1], text)),
        (ENVIRONMENT[6][0], "{} bytes ({}% high-watermark)".format(
            capacity, watermark)),
    ]

    integrity_rows = [(name, search(pattern, text)) for name, pattern in INTEGRITY]
    perf_rows = [(name, search(pattern, text)) for name, pattern in PERFORMANCE]
    epoll_rows = [(name, search(pattern, text)) for name, pattern in EPOLL]

    result = search(INTEGRITY[-1][1], text)
    verdict = "**{}**".format(result)

    if len(runs) > 1:
        repeat = ("## Repeatability\n\n"
                  "{runs}\n"
                  "{spread}\n"
                  "Each run rebuilds, loads the module, runs the full suite and "
                  "unloads again.\n\n".format(runs=runs_table(runs),
                                              spread=throughput_spread(runs)))
    else:
        repeat = ""

    doc = """# Measured results

Generated by `tools/bench_report.py` from {sources} - do not edit by hand.
It reads every `bench-output*.txt` in the project directory, so runs kept with
`--log` are included. Rerun it after a new benchmark:

```console
$ sudo ./benchmark.sh --bench-secs 5 --log bench-output-1.txt   # -2, -3, ...
$ python3 tools/bench_report.py --write
```

## Environment

{env}

## Data integrity

{integrity}

## Throughput (2 producers, 1 consumer, 4 KiB records)

The measurement window covers the producers plus the final drain, and CPU time
is the whole process (`getrusage(RUSAGE_SELF)`, user + system, all threads).

{perf}

## epoll

The reader uses `EPOLLIN|EPOLLET`, so one wakeup must be enough to drain
everything that is buffered: a single wakeup for 4096 records is the expected
result, not a missed event.

{epoll}

{repeat}## Verdict

Harness result: {verdict}

See `docs/VALIDATION.md` for what each section checks and which failure modes it
would catch.
""".format(sources=", ".join(sources),
           env=table(env_rows),
           integrity=table(integrity_rows),
           perf=table(perf_rows),
           epoll=table(epoll_rows),
           repeat=repeat,
           verdict=verdict)

    return doc


def read_log(path):
    if not os.path.exists(path):
        if any(char in path for char in "*?["):
            print("error: no log matched {} - run 'sudo ./benchmark.sh' "
                  "first".format(path), file=sys.stderr)
        else:
            print("error: {} does not exist, run 'sudo ./benchmark.sh' "
                  "first".format(path), file=sys.stderr)
        return None
    try:
        with open(path) as log:
            text = log.read()
    except OSError as exc:
        print("error: cannot read {}: {}".format(path, exc), file=sys.stderr)
        return None
    if "result" not in text:
        print("error: {} does not look like a harness log (no summary)".format(
            path), file=sys.stderr)
        return None
    return text


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", nargs="+", default=DEFAULT_INPUTS,
                        help="benchmark.sh log(s) to parse, first one is detailed "
                             "(default: %(default)s, shell globs allowed)")
    parser.add_argument("--output", default=DEFAULT_OUTPUT,
                        help="markdown file to write with --write (default: %(default)s)")
    parser.add_argument("--write", action="store_true",
                        help="write the output file instead of printing")
    args = parser.parse_args(argv)

    paths = []
    for pattern in args.input:
        matches = sorted(glob.glob(pattern))
        paths.extend(matches if matches else [pattern])

    runs = []
    for path in paths:
        text = read_log(path)
        if text is None:
            return 1
        runs.append((path, text))

    doc = render(runs)
    doc += "\n_Report generated on {}._\n".format(
        datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC"))

    if args.write:
        directory = os.path.dirname(args.output)
        if directory:
            os.makedirs(directory, exist_ok=True)
        with open(args.output, "w") as out:
            out.write(doc)
        print("wrote {}".format(args.output))
    else:
        print(doc)

    return 0


if __name__ == "__main__":
    sys.exit(main())
