# SPDX-License-Identifier: GPL-2.0

obj-m += ringbuf_driver.o

KDIR ?= /lib/modules/$(shell uname -r)/build
PWD  := $(shell pwd)
CC   ?= gcc

KERNEL_COMPILER := $(shell grep -s "CONFIG_CC_IS_CLANG=y" $(KDIR)/.config)
ifneq ($(KERNEL_COMPILER),)
LLVM_OPT := LLVM=1 CC=clang
else
LLVM_OPT :=
endif

all: modules user_test

modules:
	$(MAKE) -C $(KDIR) M=$(PWD) $(LLVM_OPT) modules

user_test: user_test.c ringbuf_ioctl.h
	$(CC) -Wall -O2 -pthread user_test.c -o user_test

clean:
	$(MAKE) -C $(KDIR) M=$(PWD) clean
	rm -f user_test

load:
	sudo insmod ringbuf_driver.ko
	sudo chmod 666 /dev/ringbuf*

unload:
	sudo rmmod ringbuf_driver

.PHONY: all modules clean load unload
