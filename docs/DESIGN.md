# Design notes

Why the driver is built the way it is, and which trade-offs were made on
purpose. Read this together with `ringbuf_driver.c`; every section maps to a
specific function.

## Shape of the driver

```
  user space                     kernel space
  ----------                     ------------
  open("/dev/ringbufN")  ---->   ringbuf_open()      minor -> &g_channels[N]
  write(N-byte record)   ---->   ringbuf_write()     copy_from_user, one shot
  read(N-byte chunk)     ---->   ringbuf_read()      copy_to_user, tail advance
  poll/epoll             ---->   ringbuf_poll()      READ_ONCE(count)
  ioctl(CLEAR/RESET/..)  ---->   ringbuf_ioctl()     validated command
  /sys/class/ringbuf_class/ringbufN/{stats,watermark,clear}

  struct ringbuf_channel
  +-------------------------------+      +---------------------------------+
  | buffer[capacity] (power of 2) |      | head   -> next write index      |
  | mask  = capacity - 1          |      | tail   -> next read index       |
  | lock, read_queue, write_queue |      | count  = bytes currently held   |
  | watermark_bytes (precomputed) |      |                                 |
  +-------------------------------+      +---------------------------------+
```

`NUM_CHANNELS` (4) independent instances share the code but nothing else: no
channel ever waits on another channel's lock.

## Data path decisions

**Sleepable mutex instead of a spinlock.** `copy_from_user()` and
`copy_to_user()` can fault and sleep, so the critical section cannot be atomic.
The cost is that a channel is serialised: throughput per channel comes from
batching (4 KiB records), not from parallel access. Alternatives considered:

* *`kfifo`* gives the ring arithmetic for free, but it hides the head/tail
  accounting that this project is meant to demonstrate, and it still needs the
  same locking and wait-queue work on top.
* *`spin_lock` + bounce buffer* would allow atomic-context signalling, but it
  buys nothing for a syscall-only device and adds a copy.

**Two wait queues.** `read_queue` is woken by writers, `write_queue` by
readers. A single queue would wake threads whose condition cannot have become
true, and with several producers on one channel that is pure overhead.

**Whole-write admission.** A `write()` either buffers all `count` bytes or
returns an error: `-EMSGSIZE` when the message can never fit (`count >
capacity`), `-EAGAIN` when it does not fit *right now* and the caller asked for
non-blocking I/O, or a blocking wait otherwise. The ring stores bytes, not
record metadata. A later `read()` may therefore return any number of currently
buffered bytes up to the requested size; applications that use records must
provide framing and choose compatible read sizes.

The validation harness deliberately uses fixed-size records and reads each one
with the same size. That verifies that the byte stream preserves ordering and
payload integrity under concurrent access; it does not turn the driver into a
general message queue.

**Wait, then re-check under the lock.** The blocking paths loop:

```c
for (;;) {
        wait_event_interruptible(queue, READ_ONCE(count) > 0);
        mutex_lock(&chan->lock);
        if (count > 0)
                break;              /* our condition held up */
        mutex_unlock(&chan->lock);  /* lost the race, sleep again */
}
```

Without the re-check, a second reader that loses the wakeup race observes an
empty channel *while holding the lock* and would have to return 0 bytes - which
`read(2)` defines as end of file. For a device that never ends, that is a bug,
not a nicety.

**Lock-free `poll()`.** `poll()` snapshots `READ_ONCE(chan->count)` without
taking the mutex, so an `epoll_wait()` never blocks behind a writer that is
faulting in a large `copy_from_user()`. This is safe because:

* every mutation of `count` is followed by a `wake_up` on the relevant queue,
  so readiness cannot be missed;
* a spurious "ready" only costs one extra syscall, which then returns `-EAGAIN`
  and blocks properly.

**Power-of-two capacity and mask indexing.** `head = (head + n) & mask` removes
a division from the hot path; the module refuses to load with a capacity that
is not a power of two between 4 KiB and 16 MiB. The same reasoning applies to
the high-watermark test: the percentage is converted to a byte threshold once
(when the parameter is set), so the write path compares integers instead of
evaluating `(count * 100) / capacity` on every record.

**Watermark flag is latched.** `high_watermark_hit` is set the first time the
channel reaches the threshold and stays set until the buffer is cleared or the
watermark is changed. When the watermark is changed, the flag is immediately
recomputed from the current byte count, so status cannot temporarily disagree
with the newly selected threshold.

## Control surface

**`CLEAR` versus `RESET`.** `CLEAR` drops buffered data and re-arms the
watermark flag but keeps the lifetime counters, so an operator can empty a
stuck channel without losing the evidence. `RESET` does everything `CLEAR` does
and zeroes the counters as well. Both are control operations on shared channel
state, so a descriptor opened read-only gets `-EBADF`. The sysfs `clear` node
has `CLEAR` semantics; `stats` shows both the data and the counters.

**Validated ioctl ABI.** The handler checks `_IOC_TYPE`, `_IOC_NR`, `_IOC_DIR`
and `_IOC_SIZE` before touching anything and answers `-ENOTTY` for anything it
does not recognise, so a mistyped command cannot be mistaken for a valid one
that happens to share a command number.

**Fixed-width UAPI types.** `struct ringbuf_status` uses `__s32`/`__u32`/`__u64`
only and has no implicit padding (80 bytes on both 32-bit and 64-bit targets).
That is why one handler can serve `.unlocked_ioctl` and `.compat_ioctl` without
a translation layer.

**One sysfs file with a multi-line snapshot.** Upstream sysfs style asks for one
value per file, and `stats` violates it deliberately: this is a debug/RAS
snapshot that a human reads in one go (and that `grep` handles fine), not an
interface. `watermark` and `clear` follow the one-value-per-file rule because
they are true controls, and both validate their input.

## Lifetime and error handling

* `alloc_chrdev_region` -> `cdev_add` -> `class_create` ->
  `device_create_with_groups`, unwound in reverse order on any failure; each
  channel's buffer is freed only if it was allocated.
* `rmmod` while a device is open fails with `EBUSY`: the VFS holds a reference
  to the module through `file_operations.owner`. The demo script shows this.
* A failed `copy_to_user`/`copy_from_user` returns `-EFAULT` without advancing
  `head`/`tail`/`count`, so a faulting fault-injection test cannot corrupt the
  ring state.

## Deliberately out of scope

* `mmap()` of the ring (needs coherent page accounting and a much stricter
  lifetime story), DMA, and zero-copy networking paths.
* Per-process isolation or permissions (the device inherits the usual udev
  defaults).
* Priority or fairness between writers; FIFO order between *messages* is
  guaranteed per channel, ordering between concurrent producers is not.

## Testing strategy

The interesting failure modes of a ring buffer are silent: a dropped record, a
duplicated record, a torn record, a swapped pair. Counting `write()` calls
cannot detect any of them, so the harness (`user_test.c`) writes self-describing
records, verifies each one on the read side, and fails the run on any deviation.
A final section moves a known 1 MiB stream with random-sized reads and writes,
so partial reads and odd wrap offsets are covered even though the record tests
use fixed sizes. The record codec itself has a device-free self test
(`--selftest`) that runs in CI, so a broken verifier cannot hide corruption.
`docs/VALIDATION.md` lists what each section would catch.
