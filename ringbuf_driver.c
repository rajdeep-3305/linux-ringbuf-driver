// SPDX-License-Identifier: GPL-2.0
/**
 * @file ringbuf_driver.c
 * @brief High-concurrency, multi-channel Linux Character Device Driver with
 *        Circular Ring Buffering, .poll (epoll/select) support, sysfs diagnostics,
 *        dynamic watermark thresholds, and IOCTL telemetry.
 * @author Rajdeep Biswas <rajdeepbiswas3305@gmail.com>
 *
 * Architecture Highlights:
 *  - Multi-Channel Minor Devices: Allocates 4 independent isolated ring buffers (/dev/ringbuf0..3).
 *  - Event-Driven I/O (.poll): Implements poll_wait on dual wait-queues for epoll/select multiplexing.
 *  - Sysfs Observability & Control:
 *      * stats (RO): Live metrics (capacity, utilization %, offsets, I/O counters, dropped frames).
 *      * clear (WO): Shell-accessible atomic buffer flush (echo 1 > clear).
 *      * watermark (RW): Dynamic buffer pressure threshold configuration (1-99%).
 *  - High-Watermark Detection: Proactively flags load spikes (>watermark threshold) with rate-limited kernel warnings.
 *  - Thread-Safe Serialization: Uses kernel mutexes to safeguard user/kernel copy operations.
 */

#include <linux/init.h>
#include <linux/module.h>
#include <linux/kernel.h>
#include <linux/fs.h>
#include <linux/cdev.h>
#include <linux/device.h>
#include <linux/slab.h>
#include <linux/uaccess.h>
#include <linux/mutex.h>
#include <linux/wait.h>
#include <linux/poll.h>
#include <linux/version.h>

#include "ringbuf_ioctl.h"

#define DRIVER_NAME "ringbuf"
#define CLASS_NAME  "ringbuf_class"
#define DEFAULT_CAPACITY (64 * 1024) /* 64 KB per channel */
#define DEFAULT_WATERMARK_PERCENT 80

MODULE_LICENSE("GPL");
MODULE_AUTHOR("Rajdeep Biswas <rajdeepbiswas3305@gmail.com>");
MODULE_DESCRIPTION("Multi-Channel Circular Ring Buffer Character Device Driver with epoll & sysfs");
MODULE_VERSION("2.1");

static int buffer_size = DEFAULT_CAPACITY;
module_param(buffer_size, int, 0644);
MODULE_PARM_DESC(buffer_size, "Channel buffer capacity in bytes (default 64KB)");

static bool debug_log = false;
module_param(debug_log, bool, 0644);
MODULE_PARM_DESC(debug_log, "Enable verbose kernel debug logging (default: false)");

struct ringbuf_channel {
    int id;
    char *buffer;
    size_t capacity;
    size_t head;
    size_t tail;
    size_t count;
    unsigned long total_written;
    unsigned long total_read;
    unsigned long dropped_bytes;
    int watermark_percent;
    int high_watermark_hit;
    struct mutex lock;
    wait_queue_head_t read_queue;
    wait_queue_head_t write_queue;
    struct device *device_node;
};

static dev_t g_dev_base;
static struct cdev g_cdev;
static struct class *g_class;
static struct ringbuf_channel g_channels[NUM_CHANNELS];

/* ========================================================================= */
/* Sysfs Attributes Implementation                                           */
/* ========================================================================= */

static ssize_t stats_show(struct device *dev, struct device_attribute *attr, char *buf)
{
    struct ringbuf_channel *chan = dev_get_drvdata(dev);
    ssize_t ret;
    size_t util_percent = 0;

    if (!chan)
        return -ENODEV;

    if (mutex_lock_interruptible(&chan->lock))
        return -ERESTARTSYS;

    if (chan->capacity > 0)
        util_percent = (chan->count * 100) / chan->capacity;

    ret = sysfs_emit(buf,
        "Channel ID:          %d\n"
        "Capacity:            %zu bytes\n"
        "Current Utilization: %zu bytes (%zu%%)\n"
        "Watermark Threshold: %d%%\n"
        "Head Offset:         %zu\n"
        "Tail Offset:         %zu\n"
        "Total Written:       %lu bytes\n"
        "Total Read:          %lu bytes\n"
        "Dropped Bytes:       %lu bytes\n"
        "High Watermark Hit:  %s\n",
        chan->id,
        chan->capacity,
        chan->count,
        util_percent,
        chan->watermark_percent,
        chan->head,
        chan->tail,
        chan->total_written,
        chan->total_read,
        chan->dropped_bytes,
        chan->high_watermark_hit ? "YES" : "NO");

    mutex_unlock(&chan->lock);
    return ret;
}
static DEVICE_ATTR_RO(stats);

static ssize_t clear_store(struct device *dev, struct device_attribute *attr, const char *buf, size_t count)
{
    struct ringbuf_channel *chan = dev_get_drvdata(dev);

    if (!chan)
        return -ENODEV;

    if (mutex_lock_interruptible(&chan->lock))
        return -ERESTARTSYS;

    chan->head = 0;
    chan->tail = 0;
    chan->count = 0;
    chan->high_watermark_hit = 0;

    mutex_unlock(&chan->lock);

    wake_up_interruptible(&chan->write_queue);
    pr_info("ringbuf%d: Buffer flushed via sysfs control\n", chan->id);

    return count;
}
static DEVICE_ATTR_WO(clear);

static ssize_t watermark_show(struct device *dev, struct device_attribute *attr, char *buf)
{
    struct ringbuf_channel *chan = dev_get_drvdata(dev);
    if (!chan)
        return -ENODEV;

    return sysfs_emit(buf, "%d\n", chan->watermark_percent);
}

static ssize_t watermark_store(struct device *dev, struct device_attribute *attr, const char *buf, size_t count)
{
    struct ringbuf_channel *chan = dev_get_drvdata(dev);
    unsigned int val;
    int ret;

    if (!chan)
        return -ENODEV;

    ret = kstrtouint(buf, 10, &val);
    if (ret < 0 || val < 1 || val > 99)
        return -EINVAL;

    if (mutex_lock_interruptible(&chan->lock))
        return -ERESTARTSYS;

    chan->watermark_percent = (int)val;
    chan->high_watermark_hit = 0; /* Reset alert flag when threshold is modified */

    mutex_unlock(&chan->lock);

    pr_info("ringbuf%d: Watermark threshold updated to %u%%\n", chan->id, val);
    return count;
}
static DEVICE_ATTR_RW(watermark);

static struct attribute *ringbuf_attrs[] = {
    &dev_attr_stats.attr,
    &dev_attr_clear.attr,
    &dev_attr_watermark.attr,
    NULL,
};
ATTRIBUTE_GROUPS(ringbuf);

/* ========================================================================= */
/* File Operations                                                           */
/* ========================================================================= */

static int ringbuf_open(struct inode *inode, struct file *filp)
{
    int minor = iminor(inode);

    if (minor >= NUM_CHANNELS) {
        pr_err("ringbuf: Invalid minor number %d requested (max %d)\n", minor, NUM_CHANNELS - 1);
        return -ENODEV;
    }

    filp->private_data = &g_channels[minor];
    if (debug_log)
        pr_info("ringbuf%d: Device opened by PID %d\n", minor, current->pid);

    return 0;
}

static int ringbuf_release(struct inode *inode, struct file *filp)
{
    struct ringbuf_channel *chan = filp->private_data;
    if (debug_log && chan)
        pr_info("ringbuf%d: Device closed by PID %d\n", chan->id, current->pid);

    return 0;
}

static __poll_t ringbuf_poll(struct file *filp, poll_table *wait)
{
    struct ringbuf_channel *chan = filp->private_data;
    __poll_t mask = 0;

    if (!chan)
        return EPOLLERR;

    poll_wait(filp, &chan->read_queue, wait);
    poll_wait(filp, &chan->write_queue, wait);

    if (mutex_lock_interruptible(&chan->lock))
        return EPOLLERR;

    if (chan->count > 0)
        mask |= EPOLLIN | EPOLLRDNORM;

    if (chan->count < chan->capacity)
        mask |= EPOLLOUT | EPOLLWRNORM;

    mutex_unlock(&chan->lock);
    return mask;
}

static ssize_t ringbuf_read(struct file *filp, char __user *user_buf, size_t count, loff_t *f_pos)
{
    struct ringbuf_channel *chan = filp->private_data;
    size_t bytes_to_read = 0;
    size_t part1 = 0, part2 = 0;

    if (!user_buf || count == 0 || !chan)
        return -EINVAL;

    if (filp->f_flags & O_NONBLOCK) {
        if (mutex_lock_interruptible(&chan->lock))
            return -ERESTARTSYS;
        if (chan->count == 0) {
            mutex_unlock(&chan->lock);
            return -EAGAIN;
        }
    } else {
        if (wait_event_interruptible(chan->read_queue, chan->count > 0))
            return -ERESTARTSYS;

        if (mutex_lock_interruptible(&chan->lock))
            return -ERESTARTSYS;
    }

    bytes_to_read = min(count, chan->count);

    /* Read potentially wrapped buffer in up to two contiguous chunks */
    if (chan->tail + bytes_to_read <= chan->capacity) {
        if (copy_to_user(user_buf, chan->buffer + chan->tail, bytes_to_read)) {
            mutex_unlock(&chan->lock);
            return -EFAULT;
        }
    } else {
        part1 = chan->capacity - chan->tail;
        part2 = bytes_to_read - part1;

        if (copy_to_user(user_buf, chan->buffer + chan->tail, part1)) {
            mutex_unlock(&chan->lock);
            return -EFAULT;
        }
        if (copy_to_user(user_buf + part1, chan->buffer, part2)) {
            mutex_unlock(&chan->lock);
            return -EFAULT;
        }
    }

    chan->tail = (chan->tail + bytes_to_read) % chan->capacity;
    chan->count -= bytes_to_read;
    chan->total_read += bytes_to_read;

    mutex_unlock(&chan->lock);

    /* Wake up waiting writers */
    wake_up_interruptible(&chan->write_queue);

    return bytes_to_read;
}

static ssize_t ringbuf_write(struct file *filp, const char __user *user_buf, size_t count, loff_t *f_pos)
{
    struct ringbuf_channel *chan = filp->private_data;
    size_t available_space = 0;
    size_t bytes_to_write = 0;
    size_t part1 = 0, part2 = 0;

    if (!user_buf || count == 0 || !chan)
        return -EINVAL;

    if (filp->f_flags & O_NONBLOCK) {
        if (mutex_lock_interruptible(&chan->lock))
            return -ERESTARTSYS;

        available_space = chan->capacity - chan->count;
        if (available_space == 0) {
            chan->dropped_bytes += count;
            mutex_unlock(&chan->lock);
            return -EAGAIN;
        }
    } else {
        if (wait_event_interruptible(chan->write_queue, chan->count < chan->capacity))
            return -ERESTARTSYS;

        if (mutex_lock_interruptible(&chan->lock))
            return -ERESTARTSYS;

        available_space = chan->capacity - chan->count;
    }

    bytes_to_write = min(count, available_space);

    /* Write potentially wrapped buffer in up to two contiguous chunks */
    if (chan->head + bytes_to_write <= chan->capacity) {
        if (copy_from_user(chan->buffer + chan->head, user_buf, bytes_to_write)) {
            mutex_unlock(&chan->lock);
            return -EFAULT;
        }
    } else {
        part1 = chan->capacity - chan->head;
        part2 = bytes_to_write - part1;

        if (copy_from_user(chan->buffer + chan->head, user_buf, part1)) {
            mutex_unlock(&chan->lock);
            return -EFAULT;
        }
        if (copy_from_user(chan->buffer, user_buf + part1, part2)) {
            mutex_unlock(&chan->lock);
            return -EFAULT;
        }
    }

    chan->head = (chan->head + bytes_to_write) % chan->capacity;
    chan->count += bytes_to_write;
    chan->total_written += bytes_to_write;

    /* High-watermark anomaly monitoring (>watermark_percent full) */
    if ((chan->count * 100) / chan->capacity >= chan->watermark_percent) {
        if (!chan->high_watermark_hit) {
            chan->high_watermark_hit = 1;
            pr_warn_ratelimited("ringbuf%d: High watermark reached (>%d%% capacity, %zu/%zu bytes)\n",
                                chan->id, chan->watermark_percent, chan->count, chan->capacity);
        }
    }

    mutex_unlock(&chan->lock);

    /* Wake up waiting readers */
    wake_up_interruptible(&chan->read_queue);

    return bytes_to_write;
}

static long ringbuf_ioctl(struct file *filp, unsigned int cmd, unsigned long arg)
{
    struct ringbuf_channel *chan = filp->private_data;
    struct ringbuf_status status;

    if (!chan)
        return -ENODEV;

    if (_IOC_TYPE(cmd) != RINGBUF_MAGIC)
        return -ENOTTY;

    switch (cmd) {
    case RINGBUF_IOCTL_RESET:
    case RINGBUF_IOCTL_CLEAR:
        if (mutex_lock_interruptible(&chan->lock))
            return -ERESTARTSYS;

        chan->head = 0;
        chan->tail = 0;
        chan->count = 0;
        chan->high_watermark_hit = 0;
        mutex_unlock(&chan->lock);

        wake_up_interruptible(&chan->write_queue);
        pr_info("ringbuf%d: Channel reset via IOCTL\n", chan->id);
        return 0;

    case RINGBUF_IOCTL_GET_STATUS:
        if (mutex_lock_interruptible(&chan->lock))
            return -ERESTARTSYS;

        status.channel_id        = chan->id;
        status.capacity          = chan->capacity;
        status.count             = chan->count;
        status.head              = chan->head;
        status.tail              = chan->tail;
        status.total_written     = chan->total_written;
        status.total_read        = chan->total_read;
        status.dropped_bytes     = chan->dropped_bytes;
        status.high_watermark_hit = chan->high_watermark_hit;

        mutex_unlock(&chan->lock);

        if (copy_to_user((void __user *)arg, &status, sizeof(status)))
            return -EFAULT;

        return 0;

    default:
        return -EINVAL;
    }
}

static const struct file_operations ringbuf_fops = {
    .owner          = THIS_MODULE,
    .open           = ringbuf_open,
    .release        = ringbuf_release,
    .poll           = ringbuf_poll,
    .read           = ringbuf_read,
    .write          = ringbuf_write,
    .unlocked_ioctl = ringbuf_ioctl,
};

/* ========================================================================= */
/* Module Lifecycle                                                          */
/* ========================================================================= */

static int __init ringbuf_init(void)
{
    int ret = 0;
    int i = 0, j = 0;

    pr_info("ringbuf: Initializing multi-channel driver (%d channels, %d bytes each)\n",
            NUM_CHANNELS, buffer_size);

    /* Allocate dynamic major number with NUM_CHANNELS minors */
    ret = alloc_chrdev_region(&g_dev_base, 0, NUM_CHANNELS, DRIVER_NAME);
    if (ret < 0) {
        pr_err("ringbuf: Failed to allocate char device region (err: %d)\n", ret);
        return ret;
    }

    cdev_init(&g_cdev, &ringbuf_fops);
    g_cdev.owner = THIS_MODULE;

    ret = cdev_add(&g_cdev, g_dev_base, NUM_CHANNELS);
    if (ret < 0) {
        pr_err("ringbuf: Failed to add cdev (err: %d)\n", ret);
        goto err_unregister_chrdev;
    }

#if LINUX_VERSION_CODE >= KERNEL_VERSION(6, 4, 0)
    g_class = class_create(CLASS_NAME);
#else
    g_class = class_create(THIS_MODULE, CLASS_NAME);
#endif
    if (IS_ERR(g_class)) {
        ret = PTR_ERR(g_class);
        pr_err("ringbuf: Failed to create sysfs class (err: %d)\n", ret);
        goto err_cdev_del;
    }

    /* Initialize each independent ring buffer channel */
    for (i = 0; i < NUM_CHANNELS; i++) {
        struct ringbuf_channel *chan = &g_channels[i];
        dev_t dev_num = MKDEV(MAJOR(g_dev_base), i);

        chan->id = i;
        chan->capacity = (buffer_size > 0) ? buffer_size : DEFAULT_CAPACITY;
        chan->buffer = kmalloc(chan->capacity, GFP_KERNEL);
        if (!chan->buffer) {
            pr_err("ringbuf%d: Failed to allocate %zu bytes for channel\n", i, chan->capacity);
            ret = -ENOMEM;
            goto err_cleanup_channels;
        }

        chan->head = 0;
        chan->tail = 0;
        chan->count = 0;
        chan->total_written = 0;
        chan->total_read = 0;
        chan->dropped_bytes = 0;
        chan->watermark_percent = DEFAULT_WATERMARK_PERCENT;
        chan->high_watermark_hit = 0;

        mutex_init(&chan->lock);
        init_waitqueue_head(&chan->read_queue);
        init_waitqueue_head(&chan->write_queue);

        /* Create /dev/ringbufN node and register sysfs attributes */
        chan->device_node = device_create_with_groups(
            g_class,
            NULL,
            dev_num,
            chan,
            ringbuf_groups,
            "ringbuf%d",
            i
        );

        if (IS_ERR(chan->device_node)) {
            ret = PTR_ERR(chan->device_node);
            pr_err("ringbuf%d: Failed to create device node (err: %d)\n", i, ret);
            kfree(chan->buffer);
            goto err_cleanup_channels;
        }

        pr_info("ringbuf%d: Ready at /dev/ringbuf%d [Major: %d, Minor: %d]\n",
                i, i, MAJOR(dev_num), MINOR(dev_num));
    }

    pr_info("ringbuf: Driver loaded successfully. Sysfs class registered at /sys/class/%s\n", CLASS_NAME);
    return 0;

err_cleanup_channels:
    for (j = 0; j < i; j++) {
        device_destroy(g_class, MKDEV(MAJOR(g_dev_base), j));
        kfree(g_channels[j].buffer);
    }
    class_destroy(g_class);
err_cdev_del:
    cdev_del(&g_cdev);
err_unregister_chrdev:
    unregister_chrdev_region(g_dev_base, NUM_CHANNELS);
    return ret;
}

static void __exit ringbuf_exit(void)
{
    int i = 0;
    pr_info("ringbuf: Unloading driver\n");

    for (i = 0; i < NUM_CHANNELS; i++) {
        device_destroy(g_class, MKDEV(MAJOR(g_dev_base), i));
        kfree(g_channels[i].buffer);
    }

    class_destroy(g_class);
    cdev_del(&g_cdev);
    unregister_chrdev_region(g_dev_base, NUM_CHANNELS);

    pr_info("ringbuf: Driver unloaded successfully\n");
}

module_init(ringbuf_init);
module_exit(ringbuf_exit);
