#include <linux/init.h>
#include <linux/module.h>
#include <linux/kernel.h>
#include <linux/fs.h>
#include <linux/cdev.h>
#include <linux/device.h>
#include <linux/version.h>

#include "ringbuf_ioctl.h"

#define DRIVER_NAME "ringbuf"
#define CLASS_NAME  "ringbuf_class"

MODULE_LICENSE("GPL");
MODULE_AUTHOR("Rajdeep Biswas <rajdeepbiswas3305@gmail.com>");
MODULE_DESCRIPTION("Circular Ring Buffer Character Device Driver");
MODULE_VERSION("0.1");

static dev_t dev_num;
static struct cdev ringbuf_cdev;
static struct class *ringbuf_class;
static struct device *ringbuf_device;

static int ringbuf_open(struct inode *inode, struct file *filp) { return 0; }
static int ringbuf_release(struct inode *inode, struct file *filp) { return 0; }

static const struct file_operations ringbuf_fops = {
    .owner   = THIS_MODULE,
    .open    = ringbuf_open,
    .release = ringbuf_release,
};

static int __init ringbuf_init(void) {
    int ret = alloc_chrdev_region(&dev_num, 0, 1, DRIVER_NAME);
    if (ret < 0) return ret;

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

    pr_info("ringbuf: module scaffolded successfully\n");
    return 0;

err_class: class_destroy(ringbuf_class);
err_cdev: cdev_del(&ringbuf_cdev);
err_unregister: unregister_chrdev_region(dev_num, 1);
    return ret;
}

static void __exit ringbuf_exit(void) {
    device_destroy(ringbuf_class, dev_num);
    class_destroy(ringbuf_class);
    cdev_del(&ringbuf_cdev);
    unregister_chrdev_region(dev_num, 1);
    pr_info("ringbuf: module unloaded\n");
}

module_init(ringbuf_init);
module_exit(ringbuf_exit);
