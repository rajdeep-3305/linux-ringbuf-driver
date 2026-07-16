# Validation

What is checked, how to check it, and what each check would actually catch.
Runtime results are summarised in `docs/RESULTS.md`, which is generated from a
run log by `tools/bench_report.py`.

## 1. Static gates (no privileges, run on every push in CI)

| Gate | Command | Proves |
|---|---|---|
| Module build | `make modules` (`W=1`) | Compiles cleanly with warnings enabled, generates BTF |
| Harness build | `make harness` | `-Wall -Wextra -Werror` clean user-space code |
| Sparse (if installed) | `make C=1 modules` | No `__user` address-space or context annotation mistakes |
| Style | `checkpatch.pl --strict -f` | Kernel coding style, SPDX, no obvious API misuse |
| Verifier self test | `make selftest` | The verifier itself: record codec (corruption, framing, truncation) and sequence tracking (gaps, wrong first sequence, wrap-around). Runs without the module or root |
| Cursory | `make check` | All available static checks in one go; module checks are explicitly skipped when matching headers are unavailable |

Measured on the development machine (kernel 7.2.9-2-cachyos, clang 23, BTF
enabled):

```
ringbuf_driver.c   total: 0 errors, 2 warnings, 0 checks, 677 lines checked
user_test.c        total: 0 errors, 0 warnings, 1 checks, 1556 lines checked
ringbuf_ioctl.h    total: 0 errors, 0 warnings, 0 checks, 70 lines checked
```

Both remaining warnings are the same line, the deliberate compatibility shim
for `class_create()` taking an owner argument before v6.4:

```c
#if LINUX_VERSION_CODE >= KERNEL_VERSION(6, 4, 0)
```

checkpatch advises against `LINUX_VERSION_CODE`, and for in-tree code it is
right. For an out-of-tree module that must build on old and new kernels it is
the standard mechanism, so it is kept and documented rather than hidden.

## 2. Runtime suite (`sudo make test`, or `sudo ./benchmark.sh`)

The harness is not a smoke test: it writes records that identify their channel,
producer and sequence number, and verifies every single one on the read side.

| Section | Check | Would catch |
|---|---|---|
| 1. Error paths | `EAGAIN` on empty read, `EMSGSIZE` above capacity, `ENOTTY` for bad commands/direction/payload size, exact-fit boundary, drop accounting | Wrong errno contracts, off-by-one capacity handling, silently swallowed errors |
| 2. ioctl semantics | `CLEAR` keeps counters, `RESET` zeroes them | Control calls that destroy telemetry, or that fail to flush |
| 3. Integrity | Independent-channel boundary check, then 2 channels x 2 producers -> 1 blocking consumer, per-producer sequence check, byte totals cross-checked against the driver counters | Cross-channel interference, dropped, duplicated, reordered or torn records; index arithmetic bugs at the wrap boundary; lost wakeups |
| 4. epoll | `EPOLLIN\|EPOLLET` reader verifying every record, wakeup count, `EPOLLOUT` transitions empty -> full -> cleared | Missing/extra wakeups, readiness that does not follow the data, control paths that do not wake waiters |
| 5. Benchmark | Timed 4 KiB stream, wall clock + `getrusage`, MiB/s, bytes per CPU-second, syscall count, all records verified | Performance regressions and, more importantly, data corruption under load |
| 6. sysfs | Telemetry snapshot, watermark bounds (`0`, `100`, non-numeric all rejected), current-data watermark recomputation, `clear` semantics | Validation gaps on the control interface |
| 7. Byte stream | 100-byte write read back as 40 + 60 bytes, then 1 MiB of pseudo-random data moved with random-sized reads and writes | Partial reads, write boundaries, and odd head/tail offsets that fixed-size record tests cannot reach |

Every phase runs under a watchdog. If a phase overruns its budget the workers
receive `SIGUSR1`, blocking syscalls return `-EINTR` (the driver's waits are
interruptible), and the run is reported as failed: a hung demo is turned into a
visible failure. Non-root runs skip the two sysfs write checks and say so.

The self test earns its place. On the first full run the harness reported one
integrity violation in the epoll phase while all 4096 records passed their
payload checks: the epoll reader expected the first record of a producer to be
sequence 1, so its very first record (sequence 0) looked like a gap. The driver
was correct and the checker was wrong, which is exactly the failure mode a
"count the syscalls" test would have missed. Sequence tracking now lives in one
helper used by both readers, and `--selftest` covers the case that was broken.

```console
$ sudo ./benchmark.sh            # build, self test, load, run, dmesg, unload
$ sudo ./benchmark.sh --records 5000 --bench-secs 10
$ sudo ./benchmark.sh --log run2.txt    # keep several runs side by side
$ ./user_test --selftest         # no root, no module
```

`benchmark.sh` always unloads the module, including on failure, and stores the
full output in `bench-output.txt` (git-ignored).

## 3. Extended checks worth running before calling it hardened

* **KASAN + lockdep** - boot a kernel with `CONFIG_KASAN=y`,
  `CONFIG_PROVE_LOCKING=y`, `CONFIG_DEBUG_ATOMIC_SLEEP=y` and rerun the suite.
  This is the closest thing to proof that there is no use-after-free of the ring
  buffers on the error paths and no lock ordering problem between channels.
* **User-copy fault injection** - with `CONFIG_FAULT_INJECTION_USERCOPY=y`,
  one can force `copy_to_user()` to fail and confirm that the ring state is
  unchanged (`-EFAULT` before any index is advanced).
* **Module lifetime** - `rmmod ringbuf_driver` while a reader is blocked must
  fail with `EBUSY`; the harness's open descriptors are the reference.
* **Repeated runs** - `for i in $(seq 20); do sudo ./benchmark.sh; done` is a
  cheap way to shake out races that a single run will not see.
* **Profiling** - `perf stat -d ./user_test --bench-secs 5` around the
  benchmark for cycles/instructions/cache behaviour, and `perf record` for
  contention between the producers and the consumer.

## 4. What this validation does not prove

* Numbers are from one machine; they are useful for before/after comparisons on
  the same host, not as absolute throughput claims.
* No NUMA, IRQ affinity or CPU hotplug testing.
* No attempt is made to test with a hostile SMP load; the harness is
  single-process and uses a handful of threads.
* Only one kernel version is exercised by default in CI; the compatibility shim
  exists precisely because other versions are not covered by tests.
* The driver is a byte stream. The harness uses fixed-size framed records, but
  it does not test arbitrary application read/write-size combinations.

## 5. Reporting results

```console
$ sudo ./benchmark.sh --bench-secs 5
$ python3 tools/bench_report.py --write    # updates docs/RESULTS.md
```

The script parses `bench-output.txt` into a markdown table: environment,
throughput, CPU efficiency, syscall count and integrity counters. Keep
`--bench-secs` identical across a repeatability set; the report refuses to
compute a spread when the logged windows differ.
