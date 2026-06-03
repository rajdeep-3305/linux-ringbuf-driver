/* SPDX-License-Identifier: GPL-2.0 */
/*
 * Definitions shared by the ringbuf driver and its user-space clients.
 *
 * The ioctl ABI uses fixed-width types only, so the layout is identical for
 * 32-bit and 64-bit user space; that is why the driver can share a single
 * handler between .unlocked_ioctl and .compat_ioctl.
 */
#ifndef _RINGBUF_IOCTL_H
#define _RINGBUF_IOCTL_H

#ifdef __KERNEL__
#include <linux/ioctl.h>
#include <linux/types.h>
#else
#include <linux/types.h>
#include <sys/ioctl.h>
#endif

#define RINGBUF_MAGIC 'R'

/* Number of independent channels exported as /dev/ringbuf[0..N-1]. */
#define NUM_CHANNELS 4

/**
 * struct ringbuf_status - telemetry snapshot of one channel
 * @channel_id: channel index (minor number of /dev/ringbufN)
 * @watermark_percent: configured high-watermark threshold (1..99)
 * @capacity: channel capacity in bytes (always a power of two)
 * @count: bytes currently buffered
 * @head: write index inside the circular buffer
 * @tail: read index inside the circular buffer
 * @total_written: lifetime bytes accepted from user space
 * @total_read: lifetime bytes delivered to user space
 * @dropped_bytes: bytes of write attempts refused for lack of space
 * @dropped_msgs: number of write attempts refused for lack of space
 * @high_watermark_hit: non-zero while the channel is above the watermark
 * @reserved: must be zero; keeps the structure free of implicit padding
 *
 * Explicit 64-bit fields and the trailing @reserved word keep the structure
 * at 80 bytes with no implicit padding, on both 32-bit and 64-bit targets.
 */
struct ringbuf_status {
	__s32 channel_id;
	__u32 watermark_percent;
	__u64 capacity;
	__u64 count;
	__u64 head;
	__u64 tail;
	__u64 total_written;
	__u64 total_read;
	__u64 dropped_bytes;
	__u64 dropped_msgs;
	__s32 high_watermark_hit;
	__u32 reserved;
};

/*
 * RINGBUF_IOCTL_CLEAR drops all buffered data and re-arms the watermark flag,
 * but keeps the lifetime counters untouched.
 * RINGBUF_IOCTL_RESET does the same and additionally zeroes every counter.
 */
#define RINGBUF_IOCTL_CLEAR _IO(RINGBUF_MAGIC, 0)
#define RINGBUF_IOCTL_RESET _IO(RINGBUF_MAGIC, 1)
#define RINGBUF_IOCTL_GET_STATUS _IOR(RINGBUF_MAGIC, 2, struct ringbuf_status)

/* One past the highest defined command number, used to reject unknown ones. */
#define RINGBUF_IOCTL_MAX 3

#endif /* _RINGBUF_IOCTL_H */
