// SPDX-License-Identifier: GPL-2.0
/*
 * Validation harness for the ringbuf character device driver.
 *
 * Sections (all driven from main()):
 *   1. error paths        - EMSGSIZE, EAGAIN, ENOTTY and boundary sizes
 *   2. ioctl semantics    - CLEAR keeps lifetime counters, RESET zeroes them
 *   3. integrity          - channels 0/1: 2 producers + 1 blocking consumer,
 *                           every record is sequence- and framing-checked
 *   4. epoll              - channel 2: EPOLLIN|EPOLLET reader + EPOLLOUT
 *                           readiness transitions
 *   5. benchmark          - channel 3: timed 4 KiB record stream, MiB/s and
 *                           CPU-time efficiency
 *   6. sysfs              - telemetry snapshot, watermark and clear controls
 *   7. byte stream        - partial reads and random-sized write/read pairs
 *
 * Every phase runs under a watchdog: if a phase overruns its budget, the
 * workers are interrupted with SIGUSR1 and the run fails instead of hanging.
 * Blocking reads and writes return -EINTR because the driver's waits are
 * interruptible, which is also how normal shutdown works.
 *
 * The exit status is non-zero if any assertion fails, so the harness doubles
 * as a manual/CI gate (see benchmark.sh).
 *
 * Copyright (C) 2026 Rajdeep Biswas <rajdeepbiswas3305@gmail.com>
 */

#define _GNU_SOURCE

#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <pthread.h>
#include <signal.h>
#include <assert.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/epoll.h>
#include <sys/ioctl.h>
#include <sys/resource.h>
#include <time.h>
#include <unistd.h>

#include "ringbuf_ioctl.h"

/* The ioctl ABI promises a fixed 80-byte layout on every target. */
static_assert(sizeof(struct ringbuf_status) == 80,
	      "struct ringbuf_status must stay 80 bytes");

/*
 * The signal handler stores flags, and only lock-free atomics are safe to use
 * in one. Refuse to build on a target where that would take a lock.
 */
static_assert(ATOMIC_BOOL_LOCK_FREE == 2,
	      "signal handler needs lock-free atomic_bool");

#define REC_SIZE 64
#define VERIFY_CHANNELS 2
#define PRODUCERS_PER_CHANNEL 2
#define DEFAULT_RECORDS 2000
#define EPOLL_CHANNEL 2
#define EPOLL_RECORDS 4096
#define BENCH_CHANNEL 3
#define BENCH_REC_SIZE 4096
#define BENCH_PRODUCERS 2
#define DEFAULT_BENCH_SECS 2U
#define STREAM_BYTES (1024 * 1024)
#define STREAM_MAX_CHUNK 8192
#define MAX_PRODUCERS 4
#define MAX_THREADS 8
#define PHASE_TIMEOUT_SECS 30.0

static atomic_bool g_shutdown;
static atomic_bool g_interrupted;
static atomic_bool g_watchdog_running;
static atomic_bool g_watchdog_tripped;
static atomic_uint g_records_ok;
static atomic_uint g_records_bad;
static atomic_uint g_write_errors;
static atomic_uint g_threads_started;
static atomic_uint g_threads_exited;
static atomic_uint g_epoll_wakeups;

static unsigned int g_checks_run;
static unsigned int g_checks_failed;
static unsigned int g_checks_skipped;
static unsigned int g_records_per_producer = DEFAULT_RECORDS;
static unsigned long g_capacity;

/* ========================================================================= */
/* Small helpers                                                             */
/* ========================================================================= */

static void check(bool ok, const char *what)
{
	g_checks_run++;
	if (ok) {
		printf("  [ ok ] %s\n", what);
	} else {
		g_checks_failed++;
		printf("  [FAIL] %s\n", what);
	}
}

static void note_skipped(const char *what)
{
	g_checks_skipped++;
	printf("  [skip] %s\n", what);
}

static double monotonic_now(void)
{
	struct timespec ts;

	clock_gettime(CLOCK_MONOTONIC, &ts);
	return (double)ts.tv_sec + (double)ts.tv_nsec / 1e9;
}

/* Deterministic pseudo-random numbers keep a failing run reproducible. */
static unsigned int stream_random(unsigned int *state)
{
	unsigned int x = *state;

	x ^= x << 13;
	x ^= x >> 17;
	x ^= x << 5;
	*state = x;

	return x;
}

static void record_init(char *rec, size_t size, int chan, int prod,
			unsigned int seq)
{
	int written;
	size_t i;

	if (size < 2)
		return;

	written = snprintf(rec, size, "CH%d P%d SEQ%010u", chan, prod, seq);
	if (written < 0)
		return;
	i = (size_t)written;
	if (i >= size)
		i = size - 1;
	for (; i < size - 1; i++)
		rec[i] = '.';
	rec[size - 1] = '\n';
}

static int record_parse(const char *rec, size_t size, int *chan, int *prod,
			unsigned int *seq)
{
	char header[64];
	int consumed = 0;
	size_t header_len = 0;
	size_t i;

	if (size < 20 || rec[size - 1] != '\n')
		return -1;

	while (header_len < size - 1 && rec[header_len] != '.')
		header_len++;
	if (header_len == size - 1 || header_len >= sizeof(header))
		return -1;

	memcpy(header, rec, header_len);
	header[header_len] = '\0';
	if (sscanf(header, "CH%d P%d SEQ%010u%n", chan, prod, seq,
		   &consumed) != 3 || (size_t)consumed != header_len)
		return -1;

	/* The padding must be untouched, otherwise the record was corrupted. */
	for (i = header_len; i < size - 1; i++)
		if (rec[i] != '.')
			return -1;

	return 0;
}

/*
 * Sequence verification. The first record of a producer must carry sequence
 * 0 and every later one must follow its predecessor. A gap is reported once
 * and the tracker resynchronises, so a single lost record does not produce a
 * cascade of violations. Unsigned arithmetic also makes the wrap-around from
 * 0xffffffff to 0 clean.
 */
struct seq_tracker {
	unsigned int last;
	bool seen;
};

static bool seq_track(struct seq_tracker *t, unsigned int seq)
{
	bool ok = t->seen ? seq == t->last + 1 : seq == 0;

	t->seen = true;
	t->last = seq;
	return ok;
}

static int status_get(int fd, struct ringbuf_status *st)
{
	memset(st, 0, sizeof(*st));
	return ioctl(fd, RINGBUF_IOCTL_GET_STATUS, st);
}

static struct ringbuf_status status_or_die(int fd)
{
	struct ringbuf_status st;

	if (status_get(fd, &st) < 0) {
		fprintf(stderr, "ioctl(GET_STATUS) failed: %s\n",
			strerror(errno));
		exit(EXIT_FAILURE);
	}

	return st;
}

static ssize_t xwrite(int fd, const void *buf, size_t len)
{
	ssize_t n = write(fd, buf, len);

	if (n != (ssize_t)len)
		fprintf(stderr, "  [warn] write(%zu) returned %zd (%s)\n", len,
			n, n < 0 ? strerror(errno) : "short write");
	return n;
}

static bool ioctl_ok(int fd, unsigned long request, const char *what)
{
	if (ioctl(fd, request) < 0) {
		fprintf(stderr, "  [error] %s: %s\n", what, strerror(errno));
		return false;
	}

	return true;
}

static int create_thread(pthread_t *thread, void *(*start)(void *),
			 void *arg, const char *what)
{
	int rc = pthread_create(thread, NULL, start, arg);

	if (rc)
		fprintf(stderr, "  [error] %s: %s\n", what, strerror(rc));

	return rc;
}

static int parse_uint_arg(const char *text, unsigned int *value)
{
	char *end;
	unsigned long parsed;

	if (!text || !*text)
		return -1;

	errno = 0;
	parsed = strtoul(text, &end, 10);
	if (errno || *end != '\0' || parsed > UINT_MAX)
		return -1;

	*value = (unsigned int)parsed;
	return 0;
}

static void wait_until_drained(int fd, unsigned int timeout_ms)
{
	unsigned int waited = 0;

	while (waited < timeout_ms) {
		if (status_or_die(fd).count == 0)
			return;
		usleep(20000);
		waited += 20;
	}

	fprintf(stderr, "  [warn] channel not drained after %u ms\n",
		timeout_ms);
}

/* ========================================================================= */
/* Signal driven shutdown and watchdog                                       */
/* ========================================================================= */

static void handle_signal(int sig)
{
	atomic_store(&g_shutdown, true);

	/* SIGUSR1 only interrupts a blocking syscall; it is not an abort. */
	if (sig != SIGUSR1)
		atomic_store(&g_interrupted, true);
}

static int install_signal_handlers(void)
{
	struct sigaction sa;

	memset(&sa, 0, sizeof(sa));
	sa.sa_handler = handle_signal;
	/* No SA_RESTART: blocked read()/write() must return -EINTR. */
	if (sigaction(SIGUSR1, &sa, NULL) < 0 ||
	    sigaction(SIGINT, &sa, NULL) < 0 ||
	    sigaction(SIGTERM, &sa, NULL) < 0) {
		fprintf(stderr, "  [error] sigaction: %s\n", strerror(errno));
		return -1;
	}

	return 0;
}

struct watchdog {
	pthread_t threads[MAX_THREADS];
	int count;
	double timeout;
	double armed_at;
};

static pthread_t g_watchdog_thread;

static void *watchdog_thread(void *arg)
{
	struct watchdog *wd = arg;
	int i;

	while (atomic_load(&g_watchdog_running)) {
		if (monotonic_now() - wd->armed_at > wd->timeout) {
			fprintf(stderr,
				"  [watchdog] phase exceeded %.0f s: interrupting %d worker(s)\n",
				wd->timeout, wd->count);
			atomic_store(&g_watchdog_tripped, true);
			atomic_store(&g_shutdown, true);
			for (i = 0; i < wd->count; i++)
				pthread_kill(wd->threads[i], SIGUSR1);
			return NULL;
		}
		usleep(100000);
	}

	return NULL;
}

static int watchdog_arm(struct watchdog *wd, double timeout)
{
	int rc;

	wd->timeout = timeout;
	wd->armed_at = monotonic_now();
	atomic_store(&g_watchdog_running, true);
	rc = create_thread(&g_watchdog_thread, watchdog_thread, wd,
			   "start watchdog");
	if (rc)
		atomic_store(&g_watchdog_running, false);

	return rc;
}

static void watchdog_disarm(void)
{
	atomic_store(&g_watchdog_running, false);
	pthread_join(g_watchdog_thread, NULL);
}

/*
 * Interrupt the blocking readers and writers: the driver's interruptible waits
 * make them return -EINTR, so the harness always terminates cleanly. The target
 * is the cumulative number of started workers, not "current exits plus n":
 * a worker that failed to open the device has already exited, and waiting for
 * one more exit would always stall until the timeout.
 */
static void stop_workers(pthread_t *threads, int n)
{
	unsigned int target = atomic_load(&g_threads_started);
	int i, round;

	atomic_store(&g_shutdown, true);

	for (round = 0; round < 100; round++) {
		if (atomic_load(&g_threads_exited) >= target)
			return;
		for (i = 0; i < n; i++)
			pthread_kill(threads[i], SIGUSR1);
		usleep(50000);
	}

	fprintf(stderr,
		"  [warning] %d worker(s) did not stop after the signal storm\n",
		n);
}

/* ========================================================================= */
/* Worker threads                                                            */
/* ========================================================================= */

struct producer_arg {
	const char *path;
	int channel;
	int producer;
	size_t rec_size;
	unsigned int records; /* record count when seconds == 0 */
	double seconds; /* > 0: stream for this long instead */
	useconds_t pace_us; /* artificial pacing for the demo sections */
};

static void *producer_thread(void *arg)
{
	struct producer_arg *pa = arg;
	double deadline =
		pa->seconds > 0.0 ? monotonic_now() + pa->seconds : 0.0;
	char rec[BENCH_REC_SIZE];
	unsigned int i = 0;
	int fd;

	atomic_fetch_add(&g_threads_started, 1);

	fd = open(pa->path, O_WRONLY);
	if (fd < 0) {
		fprintf(stderr, "producer ch%d: open(%s): %s\n", pa->channel,
			pa->path, strerror(errno));
		atomic_fetch_add(&g_write_errors, 1);
		atomic_fetch_add(&g_threads_exited, 1);
		return NULL;
	}

	for (;;) {
		ssize_t n;

		if (atomic_load(&g_shutdown))
			break;
		if (pa->seconds > 0.0) {
			if (monotonic_now() >= deadline)
				break;
		} else if (i >= pa->records) {
			break;
		}

		record_init(rec, pa->rec_size, pa->channel, pa->producer, i);
		n = write(fd, rec, pa->rec_size);
		if (n != (ssize_t)pa->rec_size) {
			if (n < 0 && errno != EINTR)
				fprintf(stderr, "producer ch%d: write: %s\n",
					pa->channel, strerror(errno));
			atomic_fetch_add(&g_write_errors, 1);
			break;
		}
		i++;
		if (pa->pace_us)
			usleep(pa->pace_us);
	}

	close(fd);
	atomic_fetch_add(&g_threads_exited, 1);

	return NULL;
}

struct consumer_arg {
	const char *path;
	int channel;
	unsigned int producers;
	size_t rec_size;
};

/*
 * Blocking reader with full record verification: every record must parse, carry
 * the right channel tag, and advance its producer's sequence number by exactly
 * one. Any deviation is counted as a violation.
 */
static void *verify_consumer_thread(void *arg)
{
	struct consumer_arg *ca = arg;
	struct seq_tracker trackers[MAX_PRODUCERS] = { 0 };
	char rec[BENCH_REC_SIZE + 1];
	int fd;

	atomic_fetch_add(&g_threads_started, 1);

	fd = open(ca->path, O_RDONLY);
	if (fd < 0) {
		fprintf(stderr, "consumer ch%d: open(%s): %s\n", ca->channel,
			ca->path, strerror(errno));
		atomic_fetch_add(&g_records_bad, 1);
		atomic_fetch_add(&g_threads_exited, 1);
		return NULL;
	}

	while (!atomic_load(&g_shutdown)) {
		int chan, prod;
		unsigned int seq;
		ssize_t n;

		n = read(fd, rec, ca->rec_size);
		if (n < 0) {
			if (errno == EINTR)
				break;
			fprintf(stderr, "consumer ch%d: read: %s\n",
				ca->channel, strerror(errno));
			atomic_fetch_add(&g_records_bad, 1);
			break;
		}
		if (n == 0) {
			/* EOF is not expected, but do not spin if it happens. */
			fprintf(stderr, "consumer ch%d: unexpected EOF\n",
				ca->channel);
			atomic_fetch_add(&g_records_bad, 1);
			break;
		}

		rec[n] = '\0';

		if (n != (ssize_t)ca->rec_size ||
		    record_parse(rec, ca->rec_size, &chan, &prod, &seq) ||
		    chan != ca->channel || prod < 0 ||
		    prod >= (int)ca->producers) {
			atomic_fetch_add(&g_records_bad, 1);
			continue;
		}

		if (!seq_track(&trackers[prod], seq)) {
			atomic_fetch_add(&g_records_bad, 1);
			continue;
		}

		atomic_fetch_add(&g_records_ok, 1);
	}

	close(fd);
	atomic_fetch_add(&g_threads_exited, 1);

	return NULL;
}

struct epoll_arg {
	const char *path;
	int channel;
};

static void *epoll_reader_thread(void *arg)
{
	struct epoll_arg *ea = arg;
	struct epoll_event ev, events[4];
	struct seq_tracker tracker = { 0 };
	unsigned int wakeups = 0;
	char rec[REC_SIZE + 1];
	int epfd, fd;
	int i;

	atomic_fetch_add(&g_threads_started, 1);

	epfd = epoll_create1(0);
	fd = open(ea->path, O_RDONLY | O_NONBLOCK);
	if (epfd < 0 || fd < 0) {
		fprintf(stderr, "epoll ch%d: %s\n", ea->channel,
			strerror(errno));
		if (epfd >= 0)
			close(epfd);
		if (fd >= 0)
			close(fd);
		atomic_fetch_add(&g_records_bad, 1);
		atomic_fetch_add(&g_threads_exited, 1);
		return NULL;
	}

	memset(&ev, 0, sizeof(ev));
	ev.events = EPOLLIN | EPOLLET;
	ev.data.fd = fd;
	if (epoll_ctl(epfd, EPOLL_CTL_ADD, fd, &ev) < 0) {
		fprintf(stderr, "epoll_ctl: %s\n", strerror(errno));
		atomic_fetch_add(&g_records_bad, 1);
		atomic_fetch_add(&g_threads_exited, 1);
		close(fd);
		close(epfd);
		return NULL;
	}

	while (!atomic_load(&g_shutdown)) {
		int nfds = epoll_wait(epfd, events, 4, 100);

		if (nfds < 0) {
			if (errno == EINTR)
				continue;
			fprintf(stderr, "epoll_wait: %s\n", strerror(errno));
			atomic_fetch_add(&g_records_bad, 1);
			break;
		}
		if (!nfds)
			continue;

		wakeups++;

		for (i = 0; i < nfds; i++) {
			for (;;) {
				int chan, prod;
				unsigned int seq;
				ssize_t n;

				/* Edge triggered: drain until -EAGAIN. */
				n = read(fd, rec, REC_SIZE);
				if (n < 0) {
					if (errno == EAGAIN ||
					    errno == EWOULDBLOCK)
						break;
					if (errno == EINTR)
						continue;
					fprintf(stderr, "epoll read: %s\n",
						strerror(errno));
					atomic_fetch_add(&g_records_bad, 1);
					break;
				}
				if (n == 0) {
					/* Do not spin on an unexpected EOF. */
					atomic_fetch_add(&g_records_bad, 1);
					break;
				}

				rec[n] = '\0';

				if (n != REC_SIZE ||
				    record_parse(rec, REC_SIZE, &chan, &prod,
						 &seq) ||
				    chan != ea->channel || prod != 0) {
					atomic_fetch_add(&g_records_bad, 1);
					continue;
				}

				if (!seq_track(&tracker, seq)) {
					atomic_fetch_add(&g_records_bad, 1);
					continue;
				}

				atomic_fetch_add(&g_records_ok, 1);
			}
		}
	}

	close(fd);
	close(epfd);
	atomic_fetch_add(&g_epoll_wakeups, wakeups);
	atomic_fetch_add(&g_threads_exited, 1);

	return NULL;
}

/* ========================================================================= */
/* Test sections                                                             */
/* ========================================================================= */

static void section_error_paths(int channel)
{
	struct ringbuf_status st;
	unsigned int dropped_msgs_before;
	unsigned int dropped_bytes_before;
	bool drop_ok;
	char path[32];
	char *big;
	ssize_t n;
	int nbfd;

	printf("\n[1/7] Error paths and boundaries (channel %d)\n", channel);

	snprintf(path, sizeof(path), "/dev/ringbuf%d", channel);
	nbfd = open(path, O_RDWR | O_NONBLOCK);
	if (nbfd < 0) {
		check(false, "open(device, O_NONBLOCK)");
		return;
	}

	if (!ioctl_ok(nbfd, RINGBUF_IOCTL_RESET, "RESET error-path channel")) {
		check(false, "reset error-path channel");
		close(nbfd);
		return;
	}

	st = status_or_die(nbfd);
	g_capacity = st.capacity;

	/* A read-only descriptor may observe status but not destroy data. */
	{
		int rofd = open(path, O_RDONLY | O_NONBLOCK);

		if (rofd < 0) {
			check(false, "open(device, O_RDONLY)");
		} else {
			errno = 0;
			n = ioctl(rofd, RINGBUF_IOCTL_CLEAR, 0);
			check(n < 0 && errno == EBADF,
			      "CLEAR on a read-only fd fails with EBADF");

			errno = 0;
			n = ioctl(rofd, RINGBUF_IOCTL_RESET, 0);
			check(n < 0 && errno == EBADF,
			      "RESET on a read-only fd fails with EBADF");

			check(status_get(rofd, &st) == 0,
			      "GET_STATUS still works on a read-only fd");
			close(rofd);
		}
	}

	printf("  capacity: %lu bytes, watermark: %u%%\n", g_capacity,
	       st.watermark_percent);
	check(st.channel_id == channel, "status reports the right channel");
	check(g_capacity > 0 && (g_capacity & (g_capacity - 1)) == 0,
	      "capacity is a power of two");

	big = malloc(g_capacity + 1);
	if (!big) {
		check(false, "malloc(capacity + 1)");
		close(nbfd);
		return;
	}
	memset(big, 'A', g_capacity + 1);

	/* empty channel: non-blocking read must not block or report EOF */
	errno = 0;
	n = read(nbfd, big, REC_SIZE);
	check(n < 0 && errno == EAGAIN, "read(empty) fails with EAGAIN");

	/* oversized message: never fits, refused with EMSGSIZE */
	errno = 0;
	n = write(nbfd, big, g_capacity + 1);
	check(n < 0 && errno == EMSGSIZE,
	      "write(capacity + 1) fails with EMSGSIZE");

	/* exact fit is allowed and must fill the channel */
	check(xwrite(nbfd, big, g_capacity) == (ssize_t)g_capacity,
	      "write(capacity) succeeds (exact fit)");

	st = status_or_die(nbfd);
	check(st.count == g_capacity, "channel is full after write(capacity)");
	check(st.high_watermark_hit != 0,
	      "high watermark flag raised when the channel fills up");

	/* one more byte: refused, and accounted for */
	dropped_msgs_before = (unsigned int)st.dropped_msgs;
	dropped_bytes_before = (unsigned int)st.dropped_bytes;
	errno = 0;
	n = write(nbfd, big, 1);
	check(n < 0 && errno == EAGAIN,
	      "write(1 byte, full channel) fails with EAGAIN");

	st = status_or_die(nbfd);
	drop_ok = st.dropped_msgs == dropped_msgs_before + 1 &&
		  st.dropped_bytes == dropped_bytes_before + 1;
	check(drop_ok,
	      "dropped message is counted exactly once (msgs and bytes)");

	/* drain it all and confirm the counters add up */
	n = read(nbfd, big, g_capacity);
	check(n == (ssize_t)g_capacity,
	      "read(capacity) returns the whole buffer");
	check(status_or_die(nbfd).count == 0,
	      "channel is empty after draining");

	errno = 0;
	n = read(nbfd, big, REC_SIZE);
	check(n < 0 && errno == EAGAIN,
	      "read(empty) is still EAGAIN after drain");

	/* unknown command number */
	errno = 0;
	n = ioctl(nbfd, _IO(RINGBUF_MAGIC, 99), 0);
	check(n < 0 && errno == ENOTTY,
	      "unknown ioctl number fails with ENOTTY");

	/* wrong direction for GET_STATUS */
	errno = 0;
	n = ioctl(nbfd, _IOW(RINGBUF_MAGIC, 2, struct ringbuf_status), &st);
	check(n < 0 && errno == ENOTTY,
	      "wrong ioctl direction fails with ENOTTY");

	/* wrong payload size for GET_STATUS */
	{
		int dummy = 0;

		errno = 0;
		n = ioctl(nbfd, _IOR(RINGBUF_MAGIC, 2, int), &dummy);
		check(n < 0 && errno == ENOTTY,
		      "GET_STATUS with a wrong payload size fails with ENOTTY");
	}

	free(big);
	close(nbfd);
}

static void section_ioctl_semantics(int channel)
{
	struct ringbuf_status st;
	char path[32];
	char rec[REC_SIZE];
	bool counters_ok;
	int fd;
	int i;

	printf("\n[2/7] ioctl semantics: CLEAR vs RESET\n");

	snprintf(path, sizeof(path), "/dev/ringbuf%d", channel);
	fd = open(path, O_RDWR | O_NONBLOCK);
	if (fd < 0) {
		check(false, "open(device)");
		return;
	}

	if (!ioctl_ok(fd, RINGBUF_IOCTL_RESET, "RESET ioctl semantics channel")) {
		check(false, "reset ioctl semantics channel");
		close(fd);
		return;
	}

	for (i = 0; i < 4; i++) {
		record_init(rec, sizeof(rec), channel, 0, i);
		xwrite(fd, rec, sizeof(rec));
	}

	for (i = 0; i < 2; i++) {
		ssize_t got = read(fd, rec, sizeof(rec));

		check(got == (ssize_t)sizeof(rec),
		      "read back a whole record before CLEAR");
	}

	st = status_or_die(fd);
	counters_ok = st.count == 2 * REC_SIZE &&
		      st.total_written == 4 * REC_SIZE &&
		      st.total_read == 2 * REC_SIZE;
	check(counters_ok, "counters track 4 writes and 2 reads");

	check(ioctl_ok(fd, RINGBUF_IOCTL_CLEAR, "CLEAR ioctl"),
	      "CLEAR ioctl succeeds");
	st = status_or_die(fd);
	counters_ok = st.count == 0 && st.total_written == 4 * REC_SIZE &&
		      st.total_read == 2 * REC_SIZE;
	check(counters_ok,
	      "CLEAR drops buffered data but keeps lifetime counters");

	check(ioctl_ok(fd, RINGBUF_IOCTL_RESET, "RESET ioctl"),
	      "RESET ioctl succeeds");
	st = status_or_die(fd);
	counters_ok = st.count == 0 && st.total_written == 0 &&
		      st.total_read == 0 && st.dropped_msgs == 0 &&
		      st.high_watermark_hit == 0;
	check(counters_ok,
	      "RESET additionally zeroes counters and the watermark flag");

	close(fd);
}

static void section_integrity(void)
{
	unsigned int ok_before = atomic_load(&g_records_ok);
	unsigned int bad_before = atomic_load(&g_records_bad);
	unsigned long expected = (unsigned long)PRODUCERS_PER_CHANNEL *
				 g_records_per_producer * REC_SIZE;
	char rec[REC_SIZE];
	char *big;
	pthread_t producers[PRODUCERS_PER_CHANNEL];
	pthread_t consumer;
	struct producer_arg pargs[PRODUCERS_PER_CHANNEL];
	struct consumer_arg carg = { 0 };
	char path[32];
	int channel0_fd;
	int channel1_fd;
	int ch, i;
	int ctl;

	printf("\n[3/7] Data integrity: %d channels x %d producers x %u records\n",
	       VERIFY_CHANNELS, PRODUCERS_PER_CHANNEL, g_records_per_producer);

	/* A full channel must not prevent a different channel from progressing. */
	channel0_fd = open("/dev/ringbuf0", O_RDWR | O_NONBLOCK);
	channel1_fd = open("/dev/ringbuf1", O_RDWR | O_NONBLOCK);
	big = malloc(g_capacity);
	if (channel0_fd < 0 || channel1_fd < 0 || !big) {
		check(false, "open independent channels and allocate test buffer");
		if (channel0_fd >= 0)
			close(channel0_fd);
		if (channel1_fd >= 0)
			close(channel1_fd);
		free(big);
	} else if (!ioctl_ok(channel0_fd, RINGBUF_IOCTL_RESET,
				    "RESET channel 0 independence test") ||
		   !ioctl_ok(channel1_fd, RINGBUF_IOCTL_RESET,
				    "RESET channel 1 independence test")) {
		check(false, "reset independent channels");
		close(channel0_fd);
		close(channel1_fd);
		free(big);
	} else {
		memset(big, 'I', g_capacity);
		record_init(rec, sizeof(rec), 1, 0, 0);
		check(xwrite(channel0_fd, big, g_capacity) == (ssize_t)g_capacity,
		      "channel 0 can fill without affecting channel 1");
		check(xwrite(channel1_fd, rec, sizeof(rec)) == (ssize_t)sizeof(rec),
		      "channel 1 accepts data while channel 0 is full");
		check(status_or_die(channel0_fd).count == g_capacity &&
			      status_or_die(channel1_fd).count == sizeof(rec),
		      "independent channels retain separate buffer state");
		ioctl_ok(channel0_fd, RINGBUF_IOCTL_CLEAR,
			 "CLEAR channel 0 independence test");
		ioctl_ok(channel1_fd, RINGBUF_IOCTL_CLEAR,
			 "CLEAR channel 1 independence test");
		close(channel0_fd);
		close(channel1_fd);
		free(big);
	}

	for (ch = 0; ch < VERIFY_CHANNELS; ch++) {
		struct watchdog wd = { 0 };
		struct ringbuf_status st;
		bool delivered_ok;
		int producers_created = 0;

		snprintf(path, sizeof(path), "/dev/ringbuf%d", ch);
		ctl = open(path, O_RDWR);
		if (ctl < 0) {
			check(false, "open(device)");
			continue;
		}
		if (!ioctl_ok(ctl, RINGBUF_IOCTL_RESET, "RESET integrity channel")) {
			check(false, "reset integrity channel");
			close(ctl);
			continue;
		}

		atomic_store(&g_shutdown, false);
		carg.path = path;
		carg.channel = ch;
		carg.producers = PRODUCERS_PER_CHANNEL;
		carg.rec_size = REC_SIZE;

		if (create_thread(&consumer, verify_consumer_thread, &carg,
				  "start integrity consumer")) {
			check(false, "start integrity consumer");
			close(ctl);
			continue;
		}
		wd.threads[wd.count++] = consumer;

		for (i = 0; i < PRODUCERS_PER_CHANNEL; i++) {
			pargs[i].path = path;
			pargs[i].channel = ch;
			pargs[i].producer = i;
			pargs[i].rec_size = REC_SIZE;
			pargs[i].records = g_records_per_producer;
			pargs[i].seconds = 0.0;
			pargs[i].pace_us = 50;
			if (create_thread(&producers[i], producer_thread, &pargs[i],
					  "start integrity producer")) {
				check(false, "start integrity producer");
				break;
			}
			producers_created++;
			wd.threads[wd.count++] = producers[i];
		}
		if (producers_created != PRODUCERS_PER_CHANNEL) {
			atomic_store(&g_shutdown, true);
			for (i = 0; i < producers_created; i++) {
				pthread_kill(producers[i], SIGUSR1);
				pthread_join(producers[i], NULL);
			}
			pthread_kill(consumer, SIGUSR1);
			pthread_join(consumer, NULL);
			close(ctl);
			continue;
		}

		if (watchdog_arm(&wd, PHASE_TIMEOUT_SECS)) {
			check(false, "start integrity watchdog");
			atomic_store(&g_shutdown, true);
			for (i = 0; i < PRODUCERS_PER_CHANNEL; i++)
				pthread_kill(producers[i], SIGUSR1);
			pthread_kill(consumer, SIGUSR1);
			for (i = 0; i < PRODUCERS_PER_CHANNEL; i++)
				pthread_join(producers[i], NULL);
			pthread_join(consumer, NULL);
			close(ctl);
			continue;
		}

		for (i = 0; i < PRODUCERS_PER_CHANNEL; i++)
			check(pthread_join(producers[i], NULL) == 0,
			      "integrity producer exited cleanly");

		wait_until_drained(ctl, 5000);
		stop_workers(&consumer, 1);
		check(pthread_join(consumer, NULL) == 0,
		      "integrity consumer exited cleanly");
		watchdog_disarm();

		st = status_or_die(ctl);
		printf("  channel %d: wrote %llu bytes, read %llu bytes (%lu expected)\n",
		       ch, (unsigned long long)st.total_written,
		       (unsigned long long)st.total_read, expected);

		delivered_ok = st.total_written == expected &&
			       st.total_read == expected && st.count == 0;
		check(delivered_ok,
		      "every byte written on the channel was delivered intact");

		close(ctl);
	}

	check(atomic_load(&g_records_bad) == bad_before,
	      "no sequence or framing violations on channels 0/1");
	check(atomic_load(&g_records_ok) - ok_before ==
		      (unsigned int)(VERIFY_CHANNELS * PRODUCERS_PER_CHANNEL *
				     g_records_per_producer),
	      "verified record count matches the number produced");
}

static void section_epoll(void)
{
	unsigned int ok_before = atomic_load(&g_records_ok);
	unsigned int bad_before = atomic_load(&g_records_bad);
	struct watchdog wd = { 0 };
	struct epoll_event ev, events[4];
	struct producer_arg parg = { 0 };
	struct epoll_arg earg = { 0 };
	pthread_t producer, reader;
	char *big;
	char path[32];
	int epfd, fd;
	int nfds;

	printf("\n[4/7] epoll: EPOLLIN|EPOLLET reader and EPOLLOUT transitions\n");

	snprintf(path, sizeof(path), "/dev/ringbuf%d", EPOLL_CHANNEL);
	fd = open(path, O_RDWR);
	if (fd < 0) {
		check(false, "open(device)");
		return;
	}
	if (!ioctl_ok(fd, RINGBUF_IOCTL_RESET, "RESET epoll channel")) {
		check(false, "reset epoll channel");
		close(fd);
		return;
	}

	atomic_store(&g_shutdown, false);
	parg.path = path;
	parg.channel = EPOLL_CHANNEL;
	parg.producer = 0;
	parg.rec_size = REC_SIZE;
	parg.records = EPOLL_RECORDS;
	parg.seconds = 0.0;
	parg.pace_us = 0;

	earg.path = path;
	earg.channel = EPOLL_CHANNEL;

	if (create_thread(&reader, epoll_reader_thread, &earg,
			  "start epoll reader")) {
		check(false, "start epoll reader");
		close(fd);
		return;
	}
	wd.threads[wd.count++] = reader;
	if (create_thread(&producer, producer_thread, &parg,
			  "start epoll producer")) {
		check(false, "start epoll producer");
		atomic_store(&g_shutdown, true);
		pthread_kill(reader, SIGUSR1);
		pthread_join(reader, NULL);
		close(fd);
		return;
	}
	wd.threads[wd.count++] = producer;

	if (watchdog_arm(&wd, PHASE_TIMEOUT_SECS)) {
		check(false, "start epoll watchdog");
		atomic_store(&g_shutdown, true);
		pthread_kill(reader, SIGUSR1);
		pthread_kill(producer, SIGUSR1);
		pthread_join(reader, NULL);
		pthread_join(producer, NULL);
		close(fd);
		return;
	}

	check(pthread_join(producer, NULL) == 0,
	      "epoll producer exited cleanly");
	wait_until_drained(fd, 5000);

	stop_workers(&reader, 1);
	check(pthread_join(reader, NULL) == 0,
	      "epoll reader exited cleanly");
	watchdog_disarm();

	printf("  epoll wakeups while streaming %u records: %u\n",
	       EPOLL_RECORDS, atomic_load(&g_epoll_wakeups));

	check(atomic_load(&g_records_bad) == bad_before,
	      "no sequence or framing violations through the epoll path");
	check(atomic_load(&g_records_ok) - ok_before == EPOLL_RECORDS,
	      "epoll reader consumed and verified every record");
	check(atomic_load(&g_epoll_wakeups) > 0,
	      "EPOLLIN wakeups were delivered to the epoll waiter");

	/* EPOLLOUT readiness: empty -> writable, full -> not writable */
	big = malloc(g_capacity);
	if (big) {
		int wfd;

		memset(big, 'B', g_capacity);

		check(ioctl_ok(fd, RINGBUF_IOCTL_CLEAR, "CLEAR EPOLLOUT channel"),
		      "CLEAR before EPOLLOUT test succeeds");

		/* Non-blocking fill: a non-empty channel cannot stall the test. */
		wfd = open(path, O_WRONLY | O_NONBLOCK);

		epfd = epoll_create1(0);
		if (wfd < 0 || epfd < 0) {
			check(false, "open EPOLLOUT descriptors");
			if (wfd >= 0)
				close(wfd);
			if (epfd >= 0)
				close(epfd);
			free(big);
			close(fd);
			return;
		}
		memset(&ev, 0, sizeof(ev));
		ev.events = EPOLLOUT;
		ev.data.fd = fd;
		if (epoll_ctl(epfd, EPOLL_CTL_ADD, fd, &ev) < 0) {
			check(false, "register EPOLLOUT descriptor");
			close(wfd);
			close(epfd);
			free(big);
			close(fd);
			return;
		}

		nfds = epoll_wait(epfd, events, 4, 500);
		check(nfds == 1 && (events[0].events & EPOLLOUT),
		      "EPOLLOUT reported while the channel has space");

		check(wfd >= 0 && xwrite(wfd, big, g_capacity) ==
					  (ssize_t)g_capacity,
		      "write(capacity) fills the channel for the EPOLLOUT test");

		nfds = epoll_wait(epfd, events, 4, 200);
		check(nfds == 0,
		      "EPOLLOUT withdrawn while the channel is full");

		check(ioctl_ok(fd, RINGBUF_IOCTL_CLEAR,
			       "CLEAR after EPOLLOUT full state"),
		      "CLEAR re-arms EPOLLOUT");
		nfds = epoll_wait(epfd, events, 4, 500);
		check(nfds == 1 && (events[0].events & EPOLLOUT),
		      "EPOLLOUT re-reported after an ioctl CLEAR");

		if (wfd >= 0)
			close(wfd);
		close(epfd);
		free(big);
	} else {
		check(false, "malloc(capacity)");
	}

	close(fd);
}

static void section_benchmark(unsigned int seconds)
{
	unsigned int ok_before = atomic_load(&g_records_ok);
	unsigned int bad_before = atomic_load(&g_records_bad);
	struct watchdog wd = { 0 };
	pthread_t producers[BENCH_PRODUCERS];
	pthread_t consumer;
	struct producer_arg pargs[BENCH_PRODUCERS];
	struct consumer_arg carg = { 0 };
	struct ringbuf_status st;
	struct rusage ru0, ru1;
	double t0, t1, wall, cpu;
	unsigned long long bytes;
	char path[32];
	int ctl;
	int i;

	printf("\n[5/7] Benchmark: %d producers x %u KiB records for %u s\n",
	       BENCH_PRODUCERS, BENCH_REC_SIZE / 1024, seconds);

	snprintf(path, sizeof(path), "/dev/ringbuf%d", BENCH_CHANNEL);
	ctl = open(path, O_RDWR);
	if (ctl < 0) {
		check(false, "open(device)");
		return;
	}
	if (!ioctl_ok(ctl, RINGBUF_IOCTL_RESET, "RESET benchmark channel")) {
		check(false, "reset benchmark channel");
		close(ctl);
		return;
	}

	atomic_store(&g_shutdown, false);
	carg.path = path;
	carg.channel = BENCH_CHANNEL;
	carg.producers = BENCH_PRODUCERS;
	carg.rec_size = BENCH_REC_SIZE;

	if (getrusage(RUSAGE_SELF, &ru0) < 0) {
		check(false, "capture benchmark start usage");
		close(ctl);
		return;
	}
	t0 = monotonic_now();

	if (create_thread(&consumer, verify_consumer_thread, &carg,
			  "start benchmark consumer")) {
		check(false, "start benchmark consumer");
		close(ctl);
		return;
	}
	wd.threads[wd.count++] = consumer;

	for (i = 0; i < BENCH_PRODUCERS; i++) {
		pargs[i].path = path;
		pargs[i].channel = BENCH_CHANNEL;
		pargs[i].producer = i;
		pargs[i].rec_size = BENCH_REC_SIZE;
		pargs[i].records = 0;
		pargs[i].seconds = (double)seconds;
		pargs[i].pace_us = 0;
		if (create_thread(&producers[i], producer_thread, &pargs[i],
				  "start benchmark producer")) {
			check(false, "start benchmark producer");
			atomic_store(&g_shutdown, true);
			for (int j = 0; j < i; j++)
				pthread_kill(producers[j], SIGUSR1);
			pthread_kill(consumer, SIGUSR1);
			for (int j = 0; j < i; j++)
				pthread_join(producers[j], NULL);
			pthread_join(consumer, NULL);
			close(ctl);
			return;
		}
		wd.threads[wd.count++] = producers[i];
	}

	if (watchdog_arm(&wd, (double)seconds + 30.0)) {
		check(false, "start benchmark watchdog");
		atomic_store(&g_shutdown, true);
		for (i = 0; i < BENCH_PRODUCERS; i++)
			pthread_kill(producers[i], SIGUSR1);
		pthread_kill(consumer, SIGUSR1);
		for (i = 0; i < BENCH_PRODUCERS; i++)
			pthread_join(producers[i], NULL);
		pthread_join(consumer, NULL);
		close(ctl);
		return;
	}

	for (i = 0; i < BENCH_PRODUCERS; i++)
		check(pthread_join(producers[i], NULL) == 0,
		      "benchmark producer exited cleanly");

	wait_until_drained(ctl, 10000);
	t1 = monotonic_now();
	if (getrusage(RUSAGE_SELF, &ru1) < 0) {
		check(false, "capture benchmark end usage");
		ru1 = ru0;
	}

	stop_workers(&consumer, 1);
	check(pthread_join(consumer, NULL) == 0,
	      "benchmark consumer exited cleanly");
	watchdog_disarm();

	st = status_or_die(ctl);
	bytes = (unsigned long long)st.total_read;
	wall = t1 - t0;
	cpu = (double)(ru1.ru_utime.tv_sec - ru0.ru_utime.tv_sec) +
	      (double)(ru1.ru_utime.tv_usec - ru0.ru_utime.tv_usec) / 1e6 +
	      (double)(ru1.ru_stime.tv_sec - ru0.ru_stime.tv_sec) +
	      (double)(ru1.ru_stime.tv_usec - ru0.ru_stime.tv_usec) / 1e6;

	printf("\n  wall time          : %.3f s (includes drain)\n", wall);
	printf("  records written    : %llu\n",
	       (unsigned long long)st.total_written / BENCH_REC_SIZE);
	printf("  bytes delivered    : %llu\n", bytes);
	printf("  write throughput   : %.1f MiB/s\n",
	       ((double)st.total_written / 1048576.0) / wall);
	printf("  read throughput    : %.1f MiB/s\n",
	       ((double)bytes / 1048576.0) / wall);
	printf("  CPU time           : %.3f s (%.0f%% of wall)\n", cpu,
	       wall > 0.0 ? 100.0 * cpu / wall : 0.0);
	printf("  bytes per CPU-s    : %.1f MiB\n",
	       cpu > 0.0 ? ((double)bytes / 1048576.0) / cpu : 0.0);
	printf("  write syscalls     : %llu (4 KiB each)\n",
	       (unsigned long long)st.total_written / BENCH_REC_SIZE);

	check(st.total_written == st.total_read && st.count == 0,
	      "all benchmark data was delivered");
	check(st.dropped_msgs == 0,
	      "blocking producers never had to drop a message");
	check(atomic_load(&g_records_bad) == bad_before,
	      "no integrity violations under sustained load");
	check(atomic_load(&g_records_ok) - ok_before ==
		      (unsigned int)(st.total_written / BENCH_REC_SIZE),
	      "every benchmark record was verified");

	close(ctl);
}

static int sysfs_read_int(const char *path, int *out)
{
	FILE *f = fopen(path, "r");
	int v;

	if (!f)
		return -1;
	if (fscanf(f, "%d", &v) != 1) {
		fclose(f);
		return -1;
	}
	fclose(f);
	*out = v;

	return 0;
}

static int sysfs_write(const char *path, const char *val)
{
	FILE *f = fopen(path, "w");
	int saved = 0;
	int rc;

	if (!f)
		return errno == EACCES ? -EACCES : -errno;

	rc = fprintf(f, "%s", val);
	if (rc < 0)
		saved = errno;
	/* fclose() may set errno itself, so keep the first failure. */
	if (fclose(f) != 0 && !saved)
		saved = errno;

	return saved ? -saved : 0;
}

static void section_sysfs(void)
{
	char path[128];
	char line[256];
	char *partial = NULL;
	unsigned int lines = 0;
	FILE *f;
	struct ringbuf_status st;
	int v;
	int rc;
	int fd = -1;

	printf("\n[6/7] sysfs telemetry and controls\n");

	snprintf(path, sizeof(path), "/sys/class/ringbuf_class/ringbuf0/stats");
	f = fopen(path, "r");
	check(f, "stats node is readable");
	if (f) {
		bool has_capacity = false, has_dropped = false;

		while (fgets(line, sizeof(line), f)) {
			if (strstr(line, "Capacity:"))
				has_capacity = true;
			if (strstr(line, "Dropped Messages:"))
				has_dropped = true;
			lines++;
		}
		fclose(f);
		printf("  %s: %u lines\n", path, lines);
		check(has_capacity && has_dropped,
		      "stats exports capacity and drop telemetry");
	}

	snprintf(path, sizeof(path),
		 "/sys/class/ringbuf_class/ringbuf0/watermark");
	rc = sysfs_read_int(path, &v);
	/*
	 * A previous interrupted run may have left 50 or 85 configured, so
	 * only require a value inside the documented range; the write tests
	 * below verify that a new value is stored.
	 */
	check(rc == 0 && v >= 1 && v <= 99,
	      "watermark reads back a valid configured value");

	fd = open("/dev/ringbuf0", O_RDWR | O_NONBLOCK);
	if (fd >= 0 && g_capacity > 0) {
		size_t partial_size = g_capacity * 3 / 4;

		partial = malloc(partial_size);
		if (partial && ioctl_ok(fd, RINGBUF_IOCTL_RESET,
					"RESET watermark test channel")) {
			memset(partial, 'W', partial_size);
			if (xwrite(fd, partial, partial_size) ==
			    (ssize_t)partial_size) {
				rc = sysfs_write(path, "50\n");
				if (rc == 0) {
					st = status_or_die(fd);
					check(st.high_watermark_hit != 0,
					      "lowering the watermark reflects current buffered data");
				} else if (rc == -EACCES) {
					note_skipped("watermark recomputation test needs root");
				} else {
					check(false, "lower watermark for recomputation test");
				}
			}
		}
		free(partial);
		ioctl_ok(fd, RINGBUF_IOCTL_CLEAR, "CLEAR watermark test channel");
		close(fd);
	}

	rc = sysfs_write(path, "85\n");
	if (rc == -EACCES) {
		note_skipped("sysfs write tests need root (re-run with sudo)");
	} else {
		check(rc == 0, "watermark accepts a valid value (85)");
		check(sysfs_read_int(path, &v) == 0 && v == 85,
		      "new watermark value reads back");
		check(sysfs_write(path, "0\n") == -EINVAL,
		      "watermark rejects 0 with EINVAL");
		check(sysfs_write(path, "100\n") == -EINVAL,
		      "watermark rejects 100 with EINVAL");
		check(sysfs_write(path, "banana\n") == -EINVAL,
		      "watermark rejects non-numeric input with EINVAL");
		check(sysfs_write(path, "80\n") == 0,
		      "watermark restored to 80");

		snprintf(path, sizeof(path),
			 "/sys/class/ringbuf_class/ringbuf0/clear");
		check(sysfs_write(path, "1\n") == 0, "clear accepts 1");
		check(sysfs_write(path, "0\n") == -EINVAL,
		      "clear rejects 0 with EINVAL");
	}
}

/*
 * The driver is a byte stream, not a message queue: reads may be shorter than
 * a write and may cross write boundaries. This section verifies that contract
 * with a known 100-byte transfer and then with random-sized transfers.
 */
static void section_byte_stream(int channel)
{
	struct ringbuf_status st;
	unsigned char *expect;
	unsigned char *rbuf;
	unsigned long written = 0;
	unsigned long read_total = 0;
	unsigned int rng = 0x9e3779b9U;
	size_t max_chunk;
	char path[32];
	bool data_ok = true;
	bool stream_ok;
	bool totals_ok;
	ssize_t n;
	size_t i;
	int fd;

	printf("\n[7/7] Byte stream: partial reads and random-size transfers\n");

	if (!g_capacity) {
		check(false, "channel capacity is known");
		return;
	}

	max_chunk = g_capacity < STREAM_MAX_CHUNK ? g_capacity : STREAM_MAX_CHUNK;
	expect = malloc(STREAM_BYTES);
	rbuf = malloc(max_chunk);
	if (!expect || !rbuf) {
		check(false, "allocate byte-stream buffers");
		free(expect);
		free(rbuf);
		return;
	}

	for (i = 0; i < STREAM_BYTES; i++)
		expect[i] = (unsigned char)(stream_random(&rng) >> 24);

	snprintf(path, sizeof(path), "/dev/ringbuf%d", channel);
	fd = open(path, O_RDWR | O_NONBLOCK);
	if (fd < 0) {
		check(false, "open(device)");
		free(expect);
		free(rbuf);
		return;
	}

	if (!ioctl_ok(fd, RINGBUF_IOCTL_RESET, "RESET byte-stream channel")) {
		check(false, "reset byte-stream channel");
		close(fd);
		free(expect);
		free(rbuf);
		return;
	}

	/* A read may be short: it consumes bytes, not records. */
	check(xwrite(fd, expect, 100) == 100, "100-byte write is accepted");
	n = read(fd, rbuf, 40);
	check(n == 40 && memcmp(rbuf, expect, 40) == 0,
	      "read(40) returns the first 40 bytes");
	n = read(fd, rbuf, 60);
	check(n == 60 && memcmp(rbuf, expect + 40, 60) == 0,
	      "read(60) returns the remaining 60 bytes");
	errno = 0;
	n = read(fd, rbuf, 1);
	check(n < 0 && errno == EAGAIN,
	      "the channel is empty after the partial reads");

	if (!ioctl_ok(fd, RINGBUF_IOCTL_RESET, "RESET before random stream")) {
		check(false, "reset before random stream");
		close(fd);
		free(expect);
		free(rbuf);
		return;
	}

	/* Mix write and read sizes so every wrap offset is exercised. */
	while (read_total < STREAM_BYTES) {
		if (written < STREAM_BYTES) {
			size_t chunk = 1 + stream_random(&rng) % max_chunk;

			if (chunk > STREAM_BYTES - written)
				chunk = STREAM_BYTES - written;

			n = write(fd, expect + written, chunk);
			if (n == (ssize_t)chunk) {
				written += chunk;
				continue;
			}
			if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
				/* The ring is full; drain it below. */
			} else {
				check(false, "random-size write failed");
				data_ok = false;
				break;
			}
		}

		{
			size_t chunk = 1 + stream_random(&rng) % max_chunk;

			if (chunk > STREAM_BYTES - read_total)
				chunk = STREAM_BYTES - read_total;

			n = read(fd, rbuf, chunk);
			if (n > 0) {
				if (memcmp(rbuf, expect + read_total,
					   (size_t)n) != 0) {
					data_ok = false;
					break;
				}
				read_total += (unsigned long)n;
			} else if (n < 0 &&
				   (errno == EAGAIN || errno == EWOULDBLOCK)) {
				if (written >= STREAM_BYTES) {
					check(false, "buffered data is unavailable");
					data_ok = false;
					break;
				}
			} else {
				check(false, "random-size read failed");
				data_ok = false;
				break;
			}
		}
	}

	stream_ok = data_ok && written == STREAM_BYTES &&
		    read_total == STREAM_BYTES;
	check(stream_ok, "random-size writes and reads arrive byte-for-byte intact");

	st = status_or_die(fd);
	totals_ok = st.total_written == STREAM_BYTES &&
		    st.total_read == STREAM_BYTES;
	totals_ok = totals_ok && st.count == 0;
	check(totals_ok, "byte counters and count match the random stream");

	close(fd);
	free(expect);
	free(rbuf);
}

/* ========================================================================= */
/* Device-free self test                                                     */
/* ========================================================================= */

/*
 * Validates the record codec used by the verifier itself. This runs without
 * the module loaded (and therefore in CI), so a broken verifier cannot hide
 * data corruption.
 */
static void section_selftest(void)
{
	char rec[BENCH_REC_SIZE];
	bool parsed;
	int chan, prod;
	unsigned int seq;

	printf("[selftest] record codec and sequence tracking\n");

	record_init(rec, REC_SIZE, 1, 2, 7);
	parsed = record_parse(rec, REC_SIZE, &chan, &prod, &seq) == 0 &&
		 chan == 1 && prod == 2 && seq == 7;
	check(parsed,
	      "record round-trips with the right channel, producer and sequence");

	record_init(rec, REC_SIZE, 0, 0, 12345678U);
	parsed = record_parse(rec, REC_SIZE, &chan, &prod, &seq) == 0 &&
		 chan == 0 && prod == 0 && seq == 12345678U;
	check(parsed, "sequence numbers survive the fixed-width field");

	record_init(rec, REC_SIZE, 0, 0, 100000000U);
	parsed = record_parse(rec, REC_SIZE, &chan, &prod, &seq) == 0 &&
		 seq == 100000000U;
	check(parsed, "nine-digit sequence numbers round-trip");

	record_init(rec, REC_SIZE, 0, 0, UINT_MAX);
	parsed = record_parse(rec, REC_SIZE, &chan, &prod, &seq) == 0 &&
		 seq == UINT_MAX;
	check(parsed, "the full 32-bit sequence range round-trips");

	record_init(rec, BENCH_REC_SIZE, 3, 1, 42);
	parsed = record_parse(rec, BENCH_REC_SIZE, &chan, &prod, &seq) == 0 &&
		 chan == 3 && prod == 1 && seq == 42;
	check(parsed, "4 KiB benchmark records use the same codec");

	record_init(rec, REC_SIZE, 1, 0, 1);
	rec[30] = 'X';
	check(record_parse(rec, REC_SIZE, &chan, &prod, &seq) != 0,
	      "corrupted payload byte is rejected");

	record_init(rec, REC_SIZE, 1, 0, 1);
	rec[REC_SIZE - 1] = 'X';
	check(record_parse(rec, REC_SIZE, &chan, &prod, &seq) != 0,
	      "missing record terminator is rejected");

	memset(rec, '?', REC_SIZE);
	check(record_parse(rec, REC_SIZE, &chan, &prod, &seq) != 0,
	      "garbage record is rejected");

	char small[16] = "CH0";

	check(record_parse(small, sizeof(small), &chan, &prod, &seq) != 0,
	      "undersized record is rejected");

	{
		struct seq_tracker t = { 0 };

		check(seq_track(&t, 0),
		      "the first record of a producer is sequence 0");
		check(seq_track(&t, 1),
		      "records that follow each other are accepted");
		check(!seq_track(&t, 3), "a missing record is reported");
		check(seq_track(&t, 4), "tracking resynchronises after a gap");

		memset(&t, 0, sizeof(t));
		check(!seq_track(&t, 1),
		      "a producer that starts above sequence 0 is rejected");

		memset(&t, 0, sizeof(t));
		check(seq_track(&t, 0), "a fresh tracker starts at sequence 0");
		t.last = 0xffffffffU;
		check(seq_track(&t, 0),
		      "sequence numbers wrap around without a false gap");
	}
}

static void print_usage(const char *prog)
{
	printf("usage: %s [--records N] [--bench-secs N] [--selftest]\n", prog);
	printf("  --records N      records per producer in the integrity test (default %u)\n",
	       DEFAULT_RECORDS);
	printf("  --bench-secs N   benchmark duration in seconds, 0 to skip (default %u)\n",
	       DEFAULT_BENCH_SECS);
	printf("  --selftest       only run the device-free record codec tests\n");
}

int main(int argc, char **argv)
{
	unsigned int bench_secs = DEFAULT_BENCH_SECS;
	unsigned int parsed;
	char path[32];
	bool failed;
	int fds[NUM_CHANNELS];
	int i;
	int ret = EXIT_SUCCESS;

	for (i = 1; i < argc; i++) {
		if (!strcmp(argv[i], "--help") || !strcmp(argv[i], "-h")) {
			print_usage(argv[0]);
			return EXIT_SUCCESS;
		}
		if (!strcmp(argv[i], "--selftest")) {
			if (install_signal_handlers() < 0)
				return EXIT_FAILURE;
			section_selftest();
			printf("\n  selftest: %u run, %u failed\n",
			       g_checks_run, g_checks_failed);
			return g_checks_failed ? EXIT_FAILURE : EXIT_SUCCESS;
		}
		if (!strcmp(argv[i], "--bench-secs")) {
			if (i + 1 >= argc ||
			    parse_uint_arg(argv[++i], &parsed) < 0) {
				fprintf(stderr, "invalid --bench-secs value\n");
				print_usage(argv[0]);
				return EXIT_FAILURE;
			}
			bench_secs = parsed;
			continue;
		}
		if (!strcmp(argv[i], "--records")) {
			if (i + 1 >= argc ||
			    parse_uint_arg(argv[++i], &parsed) < 0 || !parsed) {
				fprintf(stderr, "--records must be a positive integer\n");
				print_usage(argv[0]);
				return EXIT_FAILURE;
			}
			g_records_per_producer = parsed;
			continue;
		}
		fprintf(stderr, "unknown argument: %s\n", argv[i]);
		print_usage(argv[0]);
		return EXIT_FAILURE;
	}

	if (install_signal_handlers() < 0)
		return EXIT_FAILURE;

	printf("=================================================================\n");
	printf("   ringbuf driver validation harness (integrity, epoll, sysfs)\n");
	printf("   Author: Rajdeep Biswas <rajdeepbiswas3305@gmail.com>\n");
	printf("=================================================================\n");

	for (i = 0; i < NUM_CHANNELS; i++) {
		snprintf(path, sizeof(path), "/dev/ringbuf%d", i);
		fds[i] = open(path, O_RDWR);
		if (fds[i] < 0) {
			fprintf(stderr, "error: cannot open %s: %s\n", path,
				strerror(errno));
			fprintf(stderr,
				"hint: is the module loaded? run 'make load' or './benchmark.sh'\n");
			return EXIT_FAILURE;
		}
	}

	section_error_paths(BENCH_CHANNEL);
	section_ioctl_semantics(BENCH_CHANNEL);
	if (atomic_load(&g_interrupted)) {
		printf("\n[abort] interrupted, skipping the load sections\n");
	} else {
		section_integrity();
		section_epoll();
		if (bench_secs)
			section_benchmark(bench_secs);
		else
			printf("\n[5/7] Benchmark skipped (--bench-secs 0)\n");
		section_sysfs();
		section_byte_stream(BENCH_CHANNEL);
	}

	for (i = 0; i < NUM_CHANNELS; i++)
		close(fds[i]);

	printf("\n=================== VALIDATION SUMMARY ===================\n");
	printf("  records verified (sequence checked) : %u\n",
	       atomic_load(&g_records_ok));
	printf("  integrity violations                : %u\n",
	       atomic_load(&g_records_bad));
	printf("  failed writes                       : %u\n",
	       atomic_load(&g_write_errors));
	printf("  assertions                          : %u run, %u failed, %u skipped\n",
	       g_checks_run, g_checks_failed, g_checks_skipped);
	printf("  watchdog                            : %s\n",
	       atomic_load(&g_watchdog_tripped) ? "TRIPPED (phase timeout)" :
						  "clean");
	printf("  interrupted                         : %s\n",
	       atomic_load(&g_interrupted) ? "yes" : "no");

	failed = g_checks_failed || atomic_load(&g_records_bad) ||
		 atomic_load(&g_write_errors) ||
		 atomic_load(&g_watchdog_tripped) ||
		 atomic_load(&g_interrupted);
	printf("  result                              : %s\n",
	       failed ? "FAIL" : "PASS");
	fflush(stdout);

	if (failed)
		ret = EXIT_FAILURE;

	return ret;
}
