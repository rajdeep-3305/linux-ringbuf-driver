/* SPDX-License-Identifier: GPL-2.0 */
#ifndef RINGBUF_IOCTL_H
#define RINGBUF_IOCTL_H

#ifdef __KERNEL__
#include <linux/types.h>
#include <linux/ioctl.h>
#else
#include <stddef.h>
#include <sys/ioctl.h>
#endif

#define RINGBUF_MAGIC 'R'
#define NUM_CHANNELS  4

/* Status telemetry reported via IOCTL */
struct ringbuf_status {
    int channel_id;
    size_t capacity;
    size_t count;
    size_t head;
    size_t tail;
    unsigned long total_written;
    unsigned long total_read;
    unsigned long dropped_bytes;
    int high_watermark_hit;
};

/* IOCTL Command Definitions */
#define RINGBUF_IOCTL_RESET       _IO(RINGBUF_MAGIC, 0)
#define RINGBUF_IOCTL_GET_STATUS  _IOR(RINGBUF_MAGIC, 1, struct ringbuf_status)
#define RINGBUF_IOCTL_CLEAR       _IO(RINGBUF_MAGIC, 2)

#endif /* RINGBUF_IOCTL_H */
