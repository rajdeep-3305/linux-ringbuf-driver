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
#define DEFAULT_CAPACITY (64 * 1024)

MODULE_LICENSE("GPL");
MODULE_AUTHOR("Rajdeep Biswas <rajdeepbiswas3305@gmail.com>");
MODULE_DESCRIPTION("Multi-Channel Circular Ring Buffer Character Device Driver");
MODULE_VERSION("1.2");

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

static int ringbuf_open(struct inode *inode, struct file *filp) {
    int minor = iminor(inode);
    if (minor >= NUM_CHANNELS) return -ENODEV;
    filp->private_data = &g_channels[minor];
    return 0;
}
static int ringbuf_release(struct inode *inode, struct file *filp) { return 0; }

static ssize_t ringbuf_read(struct file *filp, char __user *user_buf, size_t count, loff_t *f_pos) {
    struct ringbuf_channel *chan = filp->private_data;
    size_t bytes_to_read, part1, part2;
    if (!user_buf || count == 0 || !chan) return -EINVAL;

    if (filp->f_flags & O_NONBLOCK) {
        if (mutex_lock_interruptible(&chan->lock)) return -ERESTARTSYS;
        if (chan->count == 0) { mutex_unlock(&chan->lock); return -EAGAIN; }
    } else {
        if (wait_event_interruptible(chan->read_queue, chan->count > 0)) return -ERESTARTSYS;
        if (mutex_lock_interruptible(&chan->lock)) return -ERESTARTSYS;
    }

    bytes_to_read = min(count, chan->count);
    if (chan->tail + bytes_to_read <= chan->capacity) {
        if (copy_to_user(user_buf, chan->buffer + chan->tail, bytes_to_read)) {
            mutex_unlock(&chan->lock);
            return -EFAULT;
        }
    } else {
        part1 = chan->capacity - chan->tail;
        part2 = bytes_to_read - part1;
        if (copy_to_user(user_buf, chan->buffer + chan->tail, part1) ||
            copy_to_user(user_buf + part1, chan->buffer, part2)) {
            mutex_unlock(&chan->lock);
            return -EFAULT;
        }
    }

    chan->tail = (chan->tail + bytes_to_read) % chan->capacity;
    chan->count -= bytes_to_read;
    chan->total_read += bytes_to_read;
    mutex_unlock(&chan->lock);

    wake_up_interruptible(&chan->write_queue);
    return bytes_to_read;
}

static ssize_t ringbuf_write(struct file *filp, const char __user *user_buf, size_t count, loff_t *f_pos) {
    struct ringbuf_channel *chan = filp->private_data;
    size_t space, bytes_to_write, part1, part2;
    if (!user_buf || count == 0 || !chan) return -EINVAL;

    if (filp->f_flags & O_NONBLOCK) {
        if (mutex_lock_interruptible(&chan->lock)) return -ERESTARTSYS;
        space = chan->capacity - chan->count;
        if (space == 0) {
            chan->dropped_bytes += count;
            mutex_unlock(&chan->lock);
            return -EAGAIN;
        }
    } else {
        if (wait_event_interruptible(chan->write_queue, chan->count < chan->capacity)) return -ERESTARTSYS;
        if (mutex_lock_interruptible(&chan->lock)) return -ERESTARTSYS;
        space = chan->capacity - chan->count;
    }

    bytes_to_write = min(count, space);
    if (chan->head + bytes_to_write <= chan->capacity) {
        if (copy_from_user(chan->buffer + chan->head, user_buf, bytes_to_write)) {
            mutex_unlock(&chan->lock);
            return -EFAULT;
        }
    } else {
        part1 = chan->capacity - chan->head;
        part2 = bytes_to_write - part1;
        if (copy_from_user(chan->buffer + chan->head, user_buf, part1) ||
            copy_from_user(chan->buffer, user_buf + part1, part2)) {
            mutex_unlock(&chan->lock);
            return -EFAULT;
        }
    }

    chan->head = (chan->head + bytes_to_write) % chan->capacity;
    chan->count += bytes_to_write;
    chan->total_written += bytes_to_write;
    mutex_unlock(&chan->lock);

    wake_up_interruptible(&chan->read_queue);
    return bytes_to_write;
}

static long ringbuf_ioctl(struct file *filp, unsigned int cmd, unsigned long arg) {
    struct ringbuf_channel *chan = filp->private_data;
    struct ringbuf_status status;

    if (!chan || _IOC_TYPE(cmd) != RINGBUF_MAGIC) return -ENOTTY;
    if (cmd == RINGBUF_IOCTL_RESET || cmd == RINGBUF_IOCTL_CLEAR) {
        if (mutex_lock_interruptible(&chan->lock)) return -ERESTARTSYS;
        chan->head = chan->tail = chan->count = 0;
        mutex_unlock(&chan->lock);
        wake_up_interruptible(&chan->write_queue);
        return 0;
    } else if (cmd == RINGBUF_IOCTL_GET_STATUS) {
        if (mutex_lock_interruptible(&chan->lock)) return -ERESTARTSYS;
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
        if (copy_to_user((void __user *)arg, &status, sizeof(status))) return -EFAULT;
        return 0;
    }
    return -EINVAL;
}

static __poll_t ringbuf_poll(struct file *filp, poll_table *wait) {
    struct ringbuf_channel *chan = filp->private_data;
    __poll_t mask = 0;
    if (!chan) return EPOLLERR;

    poll_wait(filp, &chan->read_queue, wait);
    poll_wait(filp, &chan->write_queue, wait);

    if (mutex_lock_interruptible(&chan->lock)) return EPOLLERR;
    if (chan->count > 0) mask |= EPOLLIN | EPOLLRDNORM;
    if (chan->count < chan->capacity) mask |= EPOLLOUT | EPOLLWRNORM;
    mutex_unlock(&chan->lock);
    return mask;
}

static const struct file_operations ringbuf_fops = {
    .poll           = ringbuf_poll,
    .owner          = THIS_MODULE,
    .open           = ringbuf_open,
    .release        = ringbuf_release,
    .read           = ringbuf_read,
    .write          = ringbuf_write,
    .unlocked_ioctl = ringbuf_ioctl,
};

static int __init ringbuf_init(void) {
    int ret, i, j;
    ret = alloc_chrdev_region(&g_dev_base, 0, NUM_CHANNELS, DRIVER_NAME);
    if (ret < 0) return ret;

    cdev_init(&g_cdev, &ringbuf_fops);
    ret = cdev_add(&g_cdev, g_dev_base, NUM_CHANNELS);
    if (ret < 0) { unregister_chrdev_region(g_dev_base, NUM_CHANNELS); return ret; }

#if LINUX_VERSION_CODE >= KERNEL_VERSION(6, 4, 0)
    g_class = class_create(CLASS_NAME);
#else
    g_class = class_create(THIS_MODULE, CLASS_NAME);
#endif
    if (IS_ERR(g_class)) {
        ret = PTR_ERR(g_class);
        cdev_del(&g_cdev);
        unregister_chrdev_region(g_dev_base, NUM_CHANNELS);
        return ret;
    }

    for (i = 0; i < NUM_CHANNELS; i++) {
        struct ringbuf_channel *chan = &g_channels[i];
        dev_t dev_num = MKDEV(MAJOR(g_dev_base), i);
        chan->id = i;
        chan->capacity = DEFAULT_CAPACITY;
        chan->buffer = kmalloc(chan->capacity, GFP_KERNEL);
        if (!chan->buffer) goto err_cleanup;
        chan->head = chan->tail = chan->count = 0;
        chan->total_written = chan->total_read = chan->dropped_bytes = 0;
        chan->high_watermark_hit = 0;
        mutex_init(&chan->lock);
        init_waitqueue_head(&chan->read_queue);
        init_waitqueue_head(&chan->write_queue);
        chan->device_node = device_create(g_class, NULL, dev_num, chan, "ringbuf%d", i);
        if (IS_ERR(chan->device_node)) goto err_cleanup;
    }
    pr_info("ringbuf: multi-channel support initialized (4 channels)\n");
    return 0;

err_cleanup:
    for (j = 0; j < i; j++) {
        device_destroy(g_class, MKDEV(MAJOR(g_dev_base), j));
        kfree(g_channels[j].buffer);
    }
    class_destroy(g_class);
    cdev_del(&g_cdev);
    unregister_chrdev_region(g_dev_base, NUM_CHANNELS);
    return -ENOMEM;
}

static void __exit ringbuf_exit(void) {
    int i;
    for (i = 0; i < NUM_CHANNELS; i++) {
        device_destroy(g_class, MKDEV(MAJOR(g_dev_base), i));
        kfree(g_channels[i].buffer);
    }
    class_destroy(g_class);
    cdev_del(&g_cdev);
    unregister_chrdev_region(g_dev_base, NUM_CHANNELS);
}

module_init(ringbuf_init);
module_exit(ringbuf_exit);
