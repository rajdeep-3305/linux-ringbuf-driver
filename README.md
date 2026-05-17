# Multi-Channel Linux Character Device Driver with epoll & Sysfs Telemetry

A high-concurrency Linux Loadable Kernel Module (LKM) implementing a multi-channel FIFO circular ring buffer character device (`/dev/ringbuf0` through `/dev/ringbuf3`).

Built to demonstrate low-level kernel subsystems: dynamic minor device routing, thread-safe user/kernel data streaming (`copy_to_user`/`copy_from_user`), asynchronous multiplexing via `.poll` (`epoll`/`select`), sysfs diagnostics (`/sys/class/ringbuf_class/`), dynamic watermark reconfiguration, and custom IOCTL controls.

---

## Architecture & Core Subsystems

### 1. Multi-Channel Minor Device Routing
* Allocates a pool of 4 independent minor device nodes (`/dev/ringbuf0` to `/dev/ringbuf3`).
* In `open()`, the driver resolves `iminor(inode)` to bind the file descriptor directly to an isolated ring buffer instance in `filp->private_data`.
* Channels operate independently with isolated memory allocations, wait-queues, and locks, eliminating cross-channel lock contention.

### 2. Event-Driven Asynchronous I/O (`.poll`)
* Implements `.poll = ringbuf_poll` using `poll_wait` on separate read and write wait queues.
* Fully compatible with standard Linux event multiplexers (`epoll`, `poll`, `select`).
* Returns `EPOLLIN | EPOLLRDNORM` when readable data is present, and `EPOLLOUT | EPOLLWRNORM` when buffer space is available.

### 3. Sysfs Observability & Control Interface
* Automatically registers diagnostic and control nodes under `/sys/class/ringbuf_class/ringbufN/`:
  * `stats` (Read-Only): Live telemetry of capacity, current utilization percentage, head/tail offsets, total I/O byte counts, and dropped frames.
  * `clear` (Write-Only): Allows administrators to flush buffers directly from the shell (`echo 1 > clear`).
  * `watermark` (Read-Write): Dynamically reconfigure buffer pressure alert thresholds (1–99%) at runtime via shell (`echo 85 > watermark`).

### 4. Proactive Watermark Monitoring
* Monitors buffer fullness during write operations.
* When capacity crosses the configurable high-watermark threshold (default 80%), the driver trips an anomaly flag and emits rate-limited kernel warnings (`pr_warn_ratelimited`) to alert system daemons before dropped packets occur.

### 5. Concurrency & Synchronization Model
* **Sleepable Serialization:** Employs `struct mutex` to serialize read and write paths. Because `copy_to_user()` and `copy_from_user()` can cause page faults requiring disk I/O, sleepable mutexes prevent illegal sleeping-while-atomic violations that occur with spinlocks.
* **Non-Contiguous Wrap Handling:** Dynamically handles circular buffer wrap-around in up to two contiguous chunks to guarantee zero data corruption.
* **Blocking & Non-Blocking Modes:** Integrates kernel wait-queues (`wait_event_interruptible`) alongside `O_NONBLOCK` support returning `-EAGAIN`.

---

## Project Structure

```text
.
├── Makefile                  # Kbuild module & user-space compilation script
├── benchmark.sh              # Automated benchmark & sysfs verification script
├── ringbuf_driver.c          # Multi-channel LKM with .poll, sysfs & IOCTL
├── ringbuf_ioctl.h           # Shared IOCTL command definitions & status structures
├── user_test.c               # Multi-threaded validation harness & epoll benchmark
├── .github/workflows/ci.yml  # GitHub Actions automated build pipeline
└── README.md                 # Technical documentation & architecture guide
```

---

## Building & Verification

### Prerequisites
* Linux Kernel Headers (`linux-headers-$(uname -r)`)
* GCC or Clang (`LLVM=1` supported automatically)
* Make

### Build Module and Test Suite
```bash
make
```

### Automated Benchmark & Verification Script
Run the automated end-to-end benchmark script:
```bash
./benchmark.sh
```

### Manual Step-by-Step Testing
1. **Load Driver and Set Permissions:**
   ```bash
   make load
   ```
   *(Or manually: `sudo insmod ringbuf_driver.ko && sudo chmod 666 /dev/ringbuf*`)*

2. **Verify Device Registration in Kernel Logs:**
   ```bash
   dmesg | tail -n 10
   ```
   *Output shows 4 channels dynamically initialized at `/dev/ringbuf0` through `/dev/ringbuf3`.*

3. **Run Validation Suite:**
   ```bash
   ./user_test
   ```
   *The test harness spawns concurrent reader/writer pthreads across multiple channels alongside an active `epoll` listener thread, verifying data integrity and reporting IOCTL and sysfs metrics.*

4. **Inspect Live Sysfs Diagnostics:**
   ```bash
   cat /sys/class/ringbuf_class/ringbuf0/stats
   ```

5. **Dynamically Adjust Watermark Threshold:**
   ```bash
   echo 85 | sudo tee /sys/class/ringbuf_class/ringbuf0/watermark
   ```

6. **Flush a Channel via Sysfs:**
   ```bash
   echo 1 | sudo tee /sys/class/ringbuf_class/ringbuf0/clear
   ```

7. **Unload Driver:**
   ```bash
   make unload
   ```

---

## License

GPL-2.0
