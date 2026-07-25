#!/usr/bin/env bash
# SPDX-License-Identifier: GPL-2.0
#
# End-to-end validation of the ringbuf driver:
#   build -> self test -> load -> harness -> sysfs -> dmesg -> unload
#
# Usage: sudo ./benchmark.sh [--log FILE] [harness options]
#   --log FILE            write the run log to FILE (default: bench-output.txt)
#   --records N           records per producer in the integrity phase
#   --bench-secs N        length of the throughput window, in seconds
# Exit status: 0 if the harness reports PASS, 1 otherwise.

set -euo pipefail

MODULE=ringbuf_driver
HARNESS=./user_test
LOG=bench-output.txt
FAIL=0
LOADED=0
ARGS=()

while [ $# -gt 0 ]; do
	case "$1" in
	--log)
		[ $# -ge 2 ] || { echo "error: --log needs a file name" >&2; exit 1; }
		LOG=$2
		shift 2
		continue
		;;
	esac
	ARGS+=("$1")
	shift
done

info() { printf '\n\033[1m== %s\033[0m\n' "$*"; }

# A root build leaves root-owned artifacts behind, which breaks a later
# unprivileged 'make'. Hand everything back to whoever invoked sudo.
restore_ownership() {
	[ -n "${SUDO_UID:-}" ] || return 0
	find . -maxdepth 1 -type f -user 0 \
		-exec chown "$SUDO_UID:${SUDO_GID:-$SUDO_UID}" {} + 2>/dev/null || true
	[ -f "$LOG" ] &&
		chown "$SUDO_UID:${SUDO_GID:-$SUDO_UID}" "$LOG" 2>/dev/null || true
}

cleanup() {
	if [ "$LOADED" -eq 1 ]; then
		info "unloading $MODULE"
		$SUDO rmmod "$MODULE" || true
	fi
	restore_ownership
}
trap cleanup EXIT

if [ "$(id -u)" -eq 0 ]; then
	SUDO=
elif sudo -n true 2>/dev/null; then
	SUDO=sudo
else
	echo "error: loading a kernel module needs root" >&2
	echo "       run 'sudo $0' or configure passwordless sudo" >&2
	exit 1
fi

info "building module and harness"
make -s all

info "harness self test (no device needed)"
"$HARNESS" --selftest

if lsmod | grep -q "^${MODULE}"; then
	info "removing stale $MODULE"
	$SUDO rmmod "$MODULE"
fi

info "loading $MODULE"
$SUDO insmod "${MODULE}.ko"
LOADED=1
ls -l /dev/ringbuf[0-3]

{ # run header, so a stored log is self describing
	echo "# ringbuf driver validation run"
	echo "date:        $(date -u +%Y-%m-%dT%H:%M:%SZ)"
	echo "kernel:      $(uname -r)"
	echo "cpus:        $(nproc)"
	if git rev-parse --short HEAD >/dev/null 2>&1; then
		echo "commit:      $(git rev-parse --short HEAD)"
	fi
	if [ "${#ARGS[@]}" -gt 0 ]; then
		echo "args:        ${ARGS[*]}"
	else
		echo "args:        none"
	fi
	if [ -r /proc/cpuinfo ]; then
		awk -F: '/^model name/ { print "cpu:        " $2; exit }' \
			/proc/cpuinfo
	fi
} | tee "$LOG"

info "running validation harness"
# Device nodes are root-only by default, so the harness and the sysfs
# mutation below need the same privileges as insmod even when the script
# itself was started by a user with passwordless sudo.
set +e
$SUDO "$HARNESS" "${ARGS[@]}" 2>&1 | tee -a "$LOG"
HARNESS_STATUS=${PIPESTATUS[0]}
set -e
[ "$HARNESS_STATUS" -eq 0 ] || FAIL=1

info "sysfs sample (channel 0)"
if ! cat /sys/class/ringbuf_class/ringbuf0/stats; then
	echo "error: cannot read the channel 0 stats node" >&2
	FAIL=1
fi

info "rejecting invalid sysfs input (expected to fail)"
if $SUDO sh -c 'echo 0 > /sys/class/ringbuf_class/ringbuf0/watermark' 2>/dev/null; then
	echo "error: watermark accepted an out-of-range value" >&2
	FAIL=1
else
	echo "watermark rejected 0 as expected"
fi

info "kernel log (filtered)"
$SUDO dmesg | grep -i "$MODULE" | tail -n 20 || true

info "key metrics"
grep -E 'throughput|bytes per CPU-s|records written|CPU time|records verified|integrity violations|result' \
	"$LOG" || true

info "summary"
if [ "$FAIL" -eq 0 ]; then
	echo "PASS - all sections reported success"
else
	echo "FAIL - see $LOG for details"
fi
exit "$FAIL"
