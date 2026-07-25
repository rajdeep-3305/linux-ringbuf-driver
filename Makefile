# SPDX-License-Identifier: GPL-2.0
#
# Build, load and exercise the ringbuf character device driver.
#
#   make            - build the module and the user space harness
#   make check      - static analysis (checkpatch, sparse, W=1, harness -Werror)
#   make selftest   - run the device-free record codec tests (no root needed)
#   make load       - insert the already built module
#   make unload     - remove the module
#   make test       - full end-to-end validation (needs root)
#   make format     - reformat the sources with the kernel .clang-format
#   make clean      - remove all build artefacts

obj-m += ringbuf_driver.o

HARNESS		:= user_test
KERNEL_RELEASE	:= $(shell uname -r)
KDIR		?= $(firstword $(wildcard \
			/lib/modules/$(KERNEL_RELEASE)/build \
			/usr/lib/modules/$(KERNEL_RELEASE)/build))
PWD		:= $(shell pwd)

ifeq ($(strip $(KDIR)),)
KDIR		:= /lib/modules/$(KERNEL_RELEASE)/build
endif

HARNESS_CC	?= cc
CFLAGS_HARNESS	:= -Wall -Wextra -Werror -O2 -pthread

# Modules must be built with the compiler family the running kernel was built
# with: clang-built kernels pass clang-only flags that gcc cannot handle.
KERNEL_CC_IS_CLANG := $(shell grep -qs '^CONFIG_CC_IS_CLANG=y' \
		       $(KDIR)/include/config/auto.conf $(KDIR)/.config \
		       && echo 1)
ifeq ($(KERNEL_CC_IS_CLANG),1)
KBUILD_ARGS	:= LLVM=1 CC=clang
else
KBUILD_ARGS	:=
endif

# Best effort lookup so "make check" also works on hosts without a kernel
# source tree: the in-tree script is preferred, /usr/src is a fallback.
CHECKPATCH	?= $(firstword $(wildcard $(KDIR)/scripts/checkpatch.pl \
		   /usr/src/linux*/scripts/checkpatch.pl \
		   /usr/src/*/scripts/checkpatch.pl))

.PHONY: all modules harness check check-kdir check-module check-style \
	selftest load unload test format clean

all: modules harness

modules: check-kdir
	$(MAKE) -C $(KDIR) M=$(PWD) $(KBUILD_ARGS) modules

check-kdir:
	@if [ ! -d "$(KDIR)" ]; then \
		echo "error: kernel build directory not found: $(KDIR)" >&2; \
		echo "hint: install matching kernel headers or pass KDIR=/path/to/build" >&2; \
		exit 1; \
	fi

harness: $(HARNESS)

$(HARNESS): user_test.c ringbuf_ioctl.h
	$(HARNESS_CC) $(CFLAGS_HARNESS) user_test.c -o $@

check: harness check-module check-style

check-module:
	@if [ ! -d "$(KDIR)" ]; then \
		echo "== module checks skipped: kernel build directory not found: $(KDIR) =="; \
		echo "   install matching headers or pass KDIR=/path/to/build to enable them"; \
	else \
		echo "== module: W=1 =="; \
		$(MAKE) -C $(KDIR) M=$(PWD) $(KBUILD_ARGS) W=1 modules; \
		if command -v sparse >/dev/null 2>&1; then \
			echo "== module: sparse (C=1) =="; \
			$(MAKE) -C $(KDIR) M=$(PWD) $(KBUILD_ARGS) C=1 modules; \
		else \
			echo "== sparse not installed, skipping =="; \
		fi; \
	fi

check-style:
	@echo "== harness: -Wall -Wextra -Werror =="
	$(HARNESS_CC) $(CFLAGS_HARNESS) -fsyntax-only user_test.c
	@if [ -f "$(CHECKPATCH)" ]; then \
		echo "== checkpatch --strict (file mode) =="; \
		for f in ringbuf_driver.c user_test.c ringbuf_ioctl.h; do \
			printf '%-20s ' "$$f"; \
			perl $(CHECKPATCH) --no-tree --strict --no-signoff -f $$f | \
				grep -E '^total:' || true; \
		done; \
	else \
		echo "== checkpatch.pl not found, skipping =="; \
	fi

selftest: harness
	./$(HARNESS) --selftest

load:
	@if [ ! -f ringbuf_driver.ko ]; then \
		echo "error: ringbuf_driver.ko is missing; run 'make' first" >&2; \
		exit 1; \
	fi
	sudo insmod ringbuf_driver.ko
	@ls -l /dev/ringbuf0 /dev/ringbuf1 /dev/ringbuf2 /dev/ringbuf3

unload:
	@if lsmod | grep -q '^ringbuf_driver'; then sudo rmmod ringbuf_driver; fi

test: all
	sudo env KDIR="$(KDIR)" ./benchmark.sh

format:
	clang-format -i ringbuf_driver.c ringbuf_ioctl.h user_test.c

clean:
	@if [ -d "$(KDIR)" ]; then \
		$(MAKE) -C $(KDIR) M=$(PWD) $(KBUILD_ARGS) clean; \
	else \
		echo "kernel build directory not found, skipping module clean"; \
	fi
	rm -f $(HARNESS)
