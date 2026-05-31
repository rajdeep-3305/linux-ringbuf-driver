// SPDX-License-Identifier: GPL-2.0
/*
 * Multi-channel circular ring buffer character device driver.
 *
 * Exposes NUM_CHANNELS independent FIFO channels as /dev/ringbuf[0..3].
 * Each channel supports blocking and non-blocking I/O, epoll/select
 * multiplexing through .poll, sysfs telemetry and a small ioctl surface.
 *
 * Design decisions and trade-offs are documented in docs/DESIGN.md.
 *
 * Copyright (C) 2026 Rajdeep Biswas <rajdeepbiswas3305@gmail.com>
 */

#include <linux/cdev.h>
#include <linux/device.h>
#include <linux/fs.h>
#include <linux/init.h>
#include <linux/kernel.h>
#include <linux/log2.h>
#include <linux/module.h>
#include <linux/mutex.h>
#include <linux/poll.h>
#include <linux/slab.h>
#include <linux/uaccess.h>
#include <linux/version.h>
#include <linux/wait.h>

#include "ringbuf_ioctl.h"

#define DRIVER_NAME "ringbuf"
#define CLASS_NAME "ringbuf_class"

#define DEFAULT_CAPACITY (64 * 1024)
#define MIN_CAPACITY (4 * 1024)
#define MAX_CAPACITY (16 * 1024 * 1024)
#define DEFAULT_WATERMARK_PERCENT 80

static int buffer_size = DEFAULT_CAPACITY;
module_param(buffer_size, int, 0444);
MODULE_PARM_DESC(buffer_size,
		 "Per-channel capacity in bytes (power of two, 4 KiB..16 MiB)");

static bool debug_log;
module_param(debug_log, bool, 0644);
MODULE_PARM_DESC(debug_log, "Enable verbose debug logging");

/**
 * struct ringbuf_channel - one independent FIFO channel
 * @id: channel index, equal to the minor number of the device node
 * @buffer: kmalloc'd circular buffer of @capacity bytes
 * @capacity: buffer size in bytes, always a power of two
 * @mask: @capacity - 1, used for cheap wrap-around arithmetic
 * @head: write index
 * @tail: read index
 * @count: bytes currently buffered, always 0..@capacity
 * @total_written: lifetime bytes accepted from user space
 * @total_read: lifetime bytes delivered to user space
 * @dropped_bytes: bytes of write attempts refused for lack of space
 * @dropped_msgs: number of write attempts refused for lack of space
 * @watermark_percent: configured high-watermark threshold (1..99)
 * @watermark_bytes: precomputed trigger threshold in bytes
 * @high_watermark_hit: latched flag set while the channel is above it
 * @lock: serialises the data path; sleepable because copy_*_user() may fault
 * @read_queue: waiters for "data available"
 * @write_queue: waiters for "space available"
 * @device_node: device backing /dev/ringbufN and its sysfs attributes
 */
struct ringbuf_channel {
	int id;
	char *buffer;
	size_t capacity;
	size_t mask;
	size_t head;
	size_t tail;
	size_t count;
	u64 total_written;
	u64 total_read;
	u64 dropped_bytes;
	u64 dropped_msgs;
	int watermark_percent;
	size_t watermark_bytes;
	int high_watermark_hit;
	struct mutex lock; /* serialises the data path */
	wait_queue_head_t read_queue;
	wait_queue_head_t write_queue;
	struct device *device_node;
};

static dev_t g_dev_base;
static struct cdev g_cdev;
static struct class *g_class;
static struct ringbuf_channel g_channels[NUM_CHANNELS];

/* ========================================================================= */
/* Helpers                                                                   */
/* ========================================================================= */

static size_t ringbuf_space(struct ringbuf_channel *chan)
{
	return chan->capacity - chan->count;
}

/* Must be called with chan->lock held. */
static void ringbuf_drop_data(struct ringbuf_channel *chan)
{
	chan->head = 0;
	chan->tail = 0;
	chan->count = 0;
	chan->high_watermark_hit = 0;
}

/*
 * Circular copy helpers. The transfer is performed in at most two contiguous
 * chunks; callers hold chan->lock, and on -EFAULT no index or counter is
 * advanced, so a failed copy never corrupts the ring state.
 */
static int ringbuf_copy_to_user(struct ringbuf_channel *chan, size_t pos,
				char __user *dst, size_t len)
{
	size_t part1 = min(len, chan->capacity - pos);

	if (copy_to_user(dst, chan->buffer + pos, part1))
		return -EFAULT;
	if (len > part1 && copy_to_user(dst + part1, chan->buffer, len - part1))
		return -EFAULT;

	return 0;
}

static int ringbuf_copy_from_user(struct ringbuf_channel *chan, size_t pos,
				  const char __user *src, size_t len)
{
	size_t part1 = min(len, chan->capacity - pos);

	if (copy_from_user(chan->buffer + pos, src, part1))
		return -EFAULT;
	if (len > part1 &&
	    copy_from_user(chan->buffer, src + part1, len - part1))
		return -EFAULT;

	return 0;
}

/* ========================================================================= */
/* Sysfs Attributes                                                          */
/* ========================================================================= */

/*
 * Read-only human-readable summary. sysfs prefers one value per file; this
 * node is deliberately kept as a single debug/RAS snapshot, see docs/DESIGN.md.
 */
static ssize_t stats_show(struct device *dev, struct device_attribute *attr,
			  char *buf)
{
	struct ringbuf_channel *chan = dev_get_drvdata(dev);
	size_t util = 0;
	ssize_t len;

	if (!chan)
		return -ENODEV;

	if (mutex_lock_interruptible(&chan->lock))
		return -ERESTARTSYS;

	if (chan->capacity)
		util = (chan->count * 100) / chan->capacity;

	len = sysfs_emit(buf,
			 "Channel ID:          %d\n"
			 "Capacity:            %zu bytes\n"
			 "Utilization:         %zu bytes (%zu%%)\n"
			 "Watermark:           %d%% (%zu bytes)\n"
			 "Head Offset:         %zu\n"
			 "Tail Offset:         %zu\n"
			 "Total Written:       %llu bytes\n"
			 "Total Read:          %llu bytes\n"
			 "Dropped Messages:    %llu\n"
			 "Dropped Bytes:       %llu\n"
			 "High Watermark Hit:  %s\n",
			 chan->id, chan->capacity, chan->count, util,
			 chan->watermark_percent, chan->watermark_bytes,
			 chan->head, chan->tail,
			 (unsigned long long)chan->total_written,
			 (unsigned long long)chan->total_read,
			 (unsigned long long)chan->dropped_msgs,
			 (unsigned long long)chan->dropped_bytes,
			 chan->high_watermark_hit ? "YES" : "NO");

	mutex_unlock(&chan->lock);

	return len;
}
static DEVICE_ATTR_RO(stats);

static ssize_t clear_store(struct device *dev, struct device_attribute *attr,
			   const char *buf, size_t count)
{
	struct ringbuf_channel *chan = dev_get_drvdata(dev);
	unsigned int val;
	int ret;

	if (!chan)
		return -ENODEV;

	ret = kstrtouint(buf, 10, &val);
	if (ret)
		return ret;
	if (val != 1)
		return -EINVAL;

	if (mutex_lock_interruptible(&chan->lock))
		return -ERESTARTSYS;

	ringbuf_drop_data(chan);
	mutex_unlock(&chan->lock);

	wake_up_interruptible(&chan->write_queue);
	pr_info("ringbuf%d: buffer flushed through sysfs\n", chan->id);

	return count;
}
static DEVICE_ATTR_WO(clear);

static ssize_t watermark_show(struct device *dev, struct device_attribute *attr,
			      char *buf)
{
	struct ringbuf_channel *chan = dev_get_drvdata(dev);
	int percent;

	if (!chan)
		return -ENODEV;

	if (mutex_lock_interruptible(&chan->lock))
		return -ERESTARTSYS;

	percent = chan->watermark_percent;
	mutex_unlock(&chan->lock);

	return sysfs_emit(buf, "%d\n", percent);
}

static ssize_t watermark_store(struct device *dev,
			       struct device_attribute *attr, const char *buf,
			       size_t count)
{
	struct ringbuf_channel *chan = dev_get_drvdata(dev);
	unsigned int val;
	int ret;

	if (!chan)
		return -ENODEV;

	ret = kstrtouint(buf, 10, &val);
	if (ret)
		return ret;
	if (val < 1 || val > 99)
		return -EINVAL;

	if (mutex_lock_interruptible(&chan->lock))
		return -ERESTARTSYS;

	chan->watermark_percent = val;
	chan->watermark_bytes = ((u64)chan->capacity * val) / 100;
	chan->high_watermark_hit = 0;
	mutex_unlock(&chan->lock);

	pr_info("ringbuf%d: watermark threshold set to %u%%\n", chan->id, val);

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
	unsigned int minor = iminor(inode);

	if (minor >= NUM_CHANNELS)
		return -ENODEV;

	filp->private_data = &g_channels[minor];

	if (debug_log)
		pr_info("ringbuf%u: opened by %s (pid %d)\n", minor,
			current->comm, task_pid_nr(current));

	return 0;
}

static int ringbuf_release(struct inode *inode, struct file *filp)
{
	struct ringbuf_channel *chan = filp->private_data;

	if (debug_log && chan)
		pr_info("ringbuf%d: closed by pid %d\n", chan->id,
			task_pid_nr(current));

	return 0;
}

/*
 * Lock-free on purpose: chan->count is a single word and every state change
 * is followed by a wake_up on the corresponding queue, so a spurious report
 * is harmless and no wakeup can be lost.
 */
static __poll_t ringbuf_poll(struct file *filp, poll_table *wait)
{
	struct ringbuf_channel *chan = filp->private_data;
	size_t buffered;
	__poll_t mask = 0;

	if (!chan)
		return EPOLLERR;

	poll_wait(filp, &chan->read_queue, wait);
	poll_wait(filp, &chan->write_queue, wait);

	buffered = READ_ONCE(chan->count);
	if (buffered > 0)
		mask |= EPOLLIN | EPOLLRDNORM;
	if (buffered < chan->capacity)
		mask |= EPOLLOUT | EPOLLWRNORM;

	return mask;
}

static ssize_t ringbuf_read(struct file *filp, char __user *user_buf,
			    size_t count, loff_t *f_pos)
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
		if (copy_to_user(user_buf, chan->buffer + chan->tail,
				 bytes_to_read)) {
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

static ssize_t ringbuf_write(struct file *filp, const char __user *user_buf,
			     size_t count, loff_t *f_pos)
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
		if (wait_event_interruptible(chan->write_queue,
					     chan->count < chan->capacity))
			return -ERESTARTSYS;

		if (mutex_lock_interruptible(&chan->lock))
			return -ERESTARTSYS;

		available_space = chan->capacity - chan->count;
	}

	bytes_to_write = min(count, available_space);

	/* Write potentially wrapped buffer in up to two contiguous chunks */
	if (chan->head + bytes_to_write <= chan->capacity) {
		if (copy_from_user(chan->buffer + chan->head, user_buf,
				   bytes_to_write)) {
			mutex_unlock(&chan->lock);
			return -EFAULT;
		}
	} else {
		part1 = chan->capacity - chan->head;
		part2 = bytes_to_write - part1;

		if (copy_from_user(chan->buffer + chan->head, user_buf,
				   part1)) {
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
			pr_warn_ratelimited(
				"ringbuf%d: High watermark reached (>%d%% capacity, %zu/%zu bytes)\n",
				chan->id, chan->watermark_percent, chan->count,
				chan->capacity);
		}
	}

	mutex_unlock(&chan->lock);

	/* Wake up waiting readers */
	wake_up_interruptible(&chan->read_queue);

	return bytes_to_write;
}

static long ringbuf_ioctl(struct file *filp, unsigned int cmd,
			  unsigned long arg)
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

		status.channel_id = chan->id;
		status.capacity = chan->capacity;
		status.count = chan->count;
		status.head = chan->head;
		status.tail = chan->tail;
		status.total_written = chan->total_written;
		status.total_read = chan->total_read;
		status.dropped_bytes = chan->dropped_bytes;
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
	.owner = THIS_MODULE,
	.open = ringbuf_open,
	.release = ringbuf_release,
	.poll = ringbuf_poll,
	.read = ringbuf_read,
	.write = ringbuf_write,
	.unlocked_ioctl = ringbuf_ioctl,
};

/* ========================================================================= */
/* Module Lifecycle                                                          */
/* ========================================================================= */

static int __init ringbuf_init(void)
{
	int ret;
	int i;

	if (buffer_size < MIN_CAPACITY || buffer_size > MAX_CAPACITY ||
	    !is_power_of_2(buffer_size)) {
		pr_err("ringbuf: buffer_size=%d must be a power of two between %d and %d\n",
		       buffer_size, MIN_CAPACITY, MAX_CAPACITY);
		return -EINVAL;
	}

	pr_info("ringbuf: initialising %d channels of %d bytes each\n",
		NUM_CHANNELS, buffer_size);

	ret = alloc_chrdev_region(&g_dev_base, 0, NUM_CHANNELS, DRIVER_NAME);
	if (ret) {
		pr_err("ringbuf: alloc_chrdev_region failed: %d\n", ret);
		return ret;
	}

	cdev_init(&g_cdev, &ringbuf_fops);
	g_cdev.owner = THIS_MODULE;

	ret = cdev_add(&g_cdev, g_dev_base, NUM_CHANNELS);
	if (ret) {
		pr_err("ringbuf: cdev_add failed: %d\n", ret);
		goto err_chrdev;
	}

	/*
	 * class_create() lost its owner argument in v6.4. This compatibility
	 * shim keeps the out-of-tree module buildable on older kernels.
	 */
#if LINUX_VERSION_CODE >= KERNEL_VERSION(6, 4, 0)
	g_class = class_create(CLASS_NAME);
#else
	g_class = class_create(THIS_MODULE, CLASS_NAME);
#endif
	if (IS_ERR(g_class)) {
		ret = PTR_ERR(g_class);
		pr_err("ringbuf: class_create failed: %d\n", ret);
		goto err_cdev;
	}

	for (i = 0; i < NUM_CHANNELS; i++) {
		struct ringbuf_channel *chan = &g_channels[i];
		dev_t dev = MKDEV(MAJOR(g_dev_base), i);

		chan->id = i;
		chan->capacity = buffer_size;
		chan->mask = buffer_size - 1;
		chan->watermark_percent = DEFAULT_WATERMARK_PERCENT;
		chan->watermark_bytes =
			((u64)buffer_size * DEFAULT_WATERMARK_PERCENT) / 100;

		chan->buffer = kmalloc(chan->capacity, GFP_KERNEL);
		if (!chan->buffer) {
			ret = -ENOMEM;
			goto err_channels;
		}

		mutex_init(&chan->lock);
		init_waitqueue_head(&chan->read_queue);
		init_waitqueue_head(&chan->write_queue);

		chan->device_node =
			device_create_with_groups(g_class, NULL, dev, chan,
						  ringbuf_groups, "ringbuf%d",
						  i);
		if (IS_ERR(chan->device_node)) {
			ret = PTR_ERR(chan->device_node);
			chan->device_node = NULL;
			pr_err("ringbuf%d: device_create failed: %d\n", i, ret);
			kfree(chan->buffer);
			chan->buffer = NULL;
			goto err_channels;
		}

		pr_info("ringbuf%d: ready at /dev/ringbuf%d (major %d, minor %d)\n",
			i, i, MAJOR(g_dev_base), i);
	}

	pr_info("ringbuf: driver loaded, sysfs class at /sys/class/%s\n",
		CLASS_NAME);

	return 0;

err_channels:
	for (i = 0; i < NUM_CHANNELS; i++) {
		if (g_channels[i].device_node)
			device_destroy(g_class, MKDEV(MAJOR(g_dev_base), i));
		kfree(g_channels[i].buffer);
		g_channels[i].buffer = NULL;
	}
	class_destroy(g_class);
err_cdev:
	cdev_del(&g_cdev);
err_chrdev:
	unregister_chrdev_region(g_dev_base, NUM_CHANNELS);

	return ret;
}

static void __exit ringbuf_exit(void)
{
	int i;

	for (i = 0; i < NUM_CHANNELS; i++) {
		device_destroy(g_class, MKDEV(MAJOR(g_dev_base), i));
		kfree(g_channels[i].buffer);
		g_channels[i].buffer = NULL;
	}

	class_destroy(g_class);
	cdev_del(&g_cdev);
	unregister_chrdev_region(g_dev_base, NUM_CHANNELS);

	pr_info("ringbuf: driver unloaded\n");
}

module_init(ringbuf_init);
module_exit(ringbuf_exit);

MODULE_LICENSE("GPL");
MODULE_AUTHOR("Rajdeep Biswas <rajdeepbiswas3305@gmail.com>");
MODULE_DESCRIPTION("Multi-channel circular ring buffer character device driver");
MODULE_VERSION("2.2");
