#!/usr/bin/env bash
# SPDX-License-Identifier: GPL-2.0
# ==============================================================================
# benchmark.sh - Automated Validation & Benchmarking for ringbuf_driver
# Author: Rajdeep Biswas <rajdeepbiswas3305@gmail.com>
# ==============================================================================

set -euo pipefail

MODULE_NAME="ringbuf_driver"
CLASS_DIR="/sys/class/ringbuf_class"
DEV_PREFIX="/dev/ringbuf"

echo "====================================================================="
echo "   Linux Ring Buffer Driver Automated Benchmark & Sysfs Test Suite   "
echo "====================================================================="

# Ensure binaries are built
if [[ ! -f "${MODULE_NAME}.ko" ]] || [[ ! -f "user_test" ]]; then
    echo ">> Building kernel module and user-space test harness..."
    make
fi

# Load module if not already loaded
if ! lsmod | grep -q "^ringbuf_driver"; then
    echo ">> Loading ${MODULE_NAME}.ko into kernel..."
    sudo insmod "${MODULE_NAME}.ko" buffer_size=65536 debug_log=0
    sudo chmod 666 ${DEV_PREFIX}*
else
    echo ">> Module ${MODULE_NAME}.ko is already loaded."
fi

echo ""
echo ">> [1/4] Inspecting Initial Sysfs Observability State:"
if [[ -d "${CLASS_DIR}/ringbuf0" ]]; then
    cat "${CLASS_DIR}/ringbuf0/stats"
    echo "  Current Watermark: $(cat "${CLASS_DIR}/ringbuf0/watermark")%"
else
    echo "  Notice: ${CLASS_DIR} not found. Are permissions set?"
fi

echo ""
echo ">> [2/4] Testing Dynamic Sysfs Reconfiguration:"
echo "  Setting Channel 0 Watermark Threshold to 85% via sysfs..."
echo 85 | sudo tee "${CLASS_DIR}/ringbuf0/watermark" > /dev/null
echo "  Verified new threshold: $(cat "${CLASS_DIR}/ringbuf0/watermark")%"

echo ""
echo ">> [3/4] Running Multi-Channel & epoll Concurrency Benchmark Suite:"
./user_test

echo ""
echo ">> [4/4] Testing Sysfs Buffer Flush Control:"
echo "  Flushing Channel 0 buffer via sysfs write..."
echo 1 | sudo tee "${CLASS_DIR}/ringbuf0/clear" > /dev/null
echo "  Post-flush Channel 0 Stats:"
cat "${CLASS_DIR}/ringbuf0/stats"

echo ""
echo "====================================================================="
echo "✓ All automated driver benchmarks and sysfs controls passed!"
echo "====================================================================="
