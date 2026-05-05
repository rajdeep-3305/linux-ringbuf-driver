obj-m += ringbuf_driver.o

KDIR ?= /lib/modules/$(shell uname -r)/build
PWD  := $(shell pwd)

KERNEL_COMPILER := $(shell grep -s "CONFIG_CC_IS_CLANG=y" $(KDIR)/.config)
ifneq ($(KERNEL_COMPILER),)
LLVM_OPT := LLVM=1 CC=clang
else
LLVM_OPT :=
endif

all:
	$(MAKE) -C $(KDIR) M=$(PWD) $(LLVM_OPT) modules

clean:
	$(MAKE) -C $(KDIR) M=$(PWD) clean

.PHONY: all clean
