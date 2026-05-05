#include <linux/init.h>
#include <linux/module.h>
#include <linux/kernel.h>
#include <linux/fs.h>
#include <linux/cdev.h>
#include <linux/device.h>
#include <linux/slab.h>
#include <linux/uaccess.h>
#include <linux/mutex.h>
#include <linux/version.h>

#include "ringbuf_ioctl.h"

#define DRIVER_NAME "ringbuf"
#define CLASS_NAME  "ringbuf_class"
#define DEFAULT_CAPACITY (64 * 1024)

MODULE_LICENSE("GPL");
MODULE_AUTHOR("Rajdeep Biswas <rajdeepbiswas3305@gmail.com>");
MODULE_DESCRIPTION("Circular Ring Buffer Character Device Driver");
MODULE_VERSION("0.5");

struct ringbuf_dev {
    char *buffer;
    size_t capacity;
    size_t head;
    size_t tail;
    size_t count;
    unsigned long total_written;
    unsigned long total_read;
    unsigned long dropped_bytes;
    struct mutex lock;
};

static dev_t dev_num;
static struct cdev ringbuf_cdev;
static struct class *ringbuf_class;
static struct device *ringbuf_device;
static struct ringbuf_dev ringbuf;

static int ringbuf_open(struct inode *inode, struct file *filp) {
    filp->private_data = &ringbuf;
    return 0;
}
static int ringbuf_release(struct inode *inode, struct file *filp) { return 0; }

static ssize_t ringbuf_read(struct file *filp, char __user *user_buf, size_t count, loff_t *f_pos) {
    struct ringbuf_dev *dev = filp->private_data;
    size_t bytes_to_read, part1, part2;

    if (!user_buf || count == 0) return -EINVAL;
    if (mutex_lock_interruptible(&dev->lock)) return -ERESTARTSYS;

    if (dev->count == 0) {
        mutex_unlock(&dev->lock);
        return 0;
    }

    bytes_to_read = min(count, dev->count);
    if (dev->tail + bytes_to_read <= dev->capacity) {
        if (copy_to_user(user_buf, dev->buffer + dev->tail, bytes_to_read)) {
            mutex_unlock(&dev->lock);
            return -EFAULT;
        }
    } else {
        part1 = dev->capacity - dev->tail;
        part2 = bytes_to_read - part1;
        if (copy_to_user(user_buf, dev->buffer + dev->tail, part1) ||
            copy_to_user(user_buf + part1, dev->buffer, part2)) {
            mutex_unlock(&dev->lock);
            return -EFAULT;
        }
    }

    dev->tail = (dev->tail + bytes_to_read) % dev->capacity;
    dev->count -= bytes_to_read;
    dev->total_read += bytes_to_read;
    mutex_unlock(&dev->lock);
    return bytes_to_read;
}

static ssize_t ringbuf_write(struct file *filp, const char __user *user_buf, size_t count, loff_t *f_pos) {
    struct ringbuf_dev *dev = filp->private_data;
    size_t space, bytes_to_write, part1, part2;

    if (!user_buf || count == 0) return -EINVAL;
    if (mutex_lock_interruptible(&dev->lock)) return -ERESTARTSYS;

    space = dev->capacity - dev->count;
    if (space == 0) {
        dev->dropped_bytes += count;
        mutex_unlock(&dev->lock);
        return -ENOSPC;
    }

    bytes_to_write = min(count, space);
    if (dev->head + bytes_to_write <= dev->capacity) {
        if (copy_from_user(dev->buffer + dev->head, user_buf, bytes_to_write)) {
            mutex_unlock(&dev->lock);
            return -EFAULT;
        }
    } else {
        part1 = dev->capacity - dev->head;
        part2 = bytes_to_write - part1;
        if (copy_from_user(dev->buffer + dev->head, user_buf, part1) ||
            copy_from_user(dev->buffer, user_buf + part1, part2)) {
            mutex_unlock(&dev->lock);
            return -EFAULT;
        }
    }

    dev->head = (dev->head + bytes_to_write) % dev->capacity;
    dev->count += bytes_to_write;
    dev->total_written += bytes_to_write;
    mutex_unlock(&dev->lock);
    return bytes_to_write;
}

static const struct file_operations ringbuf_fops = {
    .owner   = THIS_MODULE,
    .open    = ringbuf_open,
    .release = ringbuf_release,
    .read    = ringbuf_read,
    .write   = ringbuf_write,
};

static int __init ringbuf_init(void) {
    int ret;
    ringbuf.capacity = DEFAULT_CAPACITY;
    ringbuf.buffer = kmalloc(ringbuf.capacity, GFP_KERNEL);
    if (!ringbuf.buffer) return -ENOMEM;

    ringbuf.head = ringbuf.tail = ringbuf.count = 0;
    ringbuf.total_written = ringbuf.total_read = ringbuf.dropped_bytes = 0;
    mutex_init(&ringbuf.lock);

    ret = alloc_chrdev_region(&dev_num, 0, 1, DRIVER_NAME);
    if (ret < 0) { kfree(ringbuf.buffer); return ret; }

    cdev_init(&ringbuf_cdev, &ringbuf_fops);
    ret = cdev_add(&ringbuf_cdev, dev_num, 1);
    if (ret < 0) goto err_unregister;

#if LINUX_VERSION_CODE >= KERNEL_VERSION(6, 4, 0)
    ringbuf_class = class_create(CLASS_NAME);
#else
    ringbuf_class = class_create(THIS_MODULE, CLASS_NAME);
#endif
    if (IS_ERR(ringbuf_class)) { ret = PTR_ERR(ringbuf_class); goto err_cdev; }

    ringbuf_device = device_create(ringbuf_class, NULL, dev_num, NULL, DRIVER_NAME "0");
    if (IS_ERR(ringbuf_device)) { ret = PTR_ERR(ringbuf_device); goto err_class; }

    pr_info("ringbuf: buffer initialized (%zu bytes)\n", ringbuf.capacity);
    return 0;

err_class: class_destroy(ringbuf_class);
err_cdev: cdev_del(&ringbuf_cdev);
err_unregister: unregister_chrdev_region(dev_num, 1);
    kfree(ringbuf.buffer);
    return ret;
}

static void __exit ringbuf_exit(void) {
    device_destroy(ringbuf_class, dev_num);
    class_destroy(ringbuf_class);
    cdev_del(&ringbuf_cdev);
    unregister_chrdev_region(dev_num, 1);
    kfree(ringbuf.buffer);
    pr_info("ringbuf: unloaded and freed\n");
}

module_init(ringbuf_init);
module_exit(ringbuf_exit);
