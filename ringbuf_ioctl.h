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

struct ringbuf_status {
    size_t capacity;
    size_t count;
    size_t head;
    size_t tail;
    unsigned long total_written;
    unsigned long total_read;
    unsigned long dropped_bytes;
};

#define RINGBUF_IOCTL_RESET       _IO(RINGBUF_MAGIC, 0)
#define RINGBUF_IOCTL_GET_STATUS  _IOR(RINGBUF_MAGIC, 1, struct ringbuf_status)

#endif /* RINGBUF_IOCTL_H */
