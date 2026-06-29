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
#include <pthread.h>
#include <signal.h>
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

static void record_init(char *rec, size_t size, int chan, int prod,
			unsigned int seq)
{
	size_t i;

	i = (size_t)snprintf(rec, size, "CH%d P%d SEQ%08u", chan, prod, seq);
	for (; i < size - 1; i++)
		rec[i] = '.';
	rec[size - 1] = '\n';
}

static int record_parse(const char *rec, size_t size, int *chan, int *prod,
			unsigned int *seq)
{
	int consumed = 0;
	size_t i;

	if (size < 20 || rec[size - 1] != '\n')
		return -1;

	if (sscanf(rec, "CH%d P%d SEQ%08u%n", chan, prod, seq, &consumed) != 3)
		return -1;

	/* The padding must be untouched, otherwise the record was corrupted. */
	for (i = (size_t)consumed; i < size - 1; i++)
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

static void install_signal_handlers(void)
{
	struct sigaction sa;

	memset(&sa, 0, sizeof(sa));
	sa.sa_handler = handle_signal;
	/* No SA_RESTART: blocked read()/write() must return -EINTR. */
	sigaction(SIGUSR1, &sa, NULL);
	sigaction(SIGINT, &sa, NULL);
	sigaction(SIGTERM, &sa, NULL);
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

static void watchdog_arm(struct watchdog *wd, double timeout)
{
	wd->timeout = timeout;
	wd->armed_at = monotonic_now();
	atomic_store(&g_watchdog_running, true);
	pthread_create(&g_watchdog_thread, NULL, watchdog_thread, wd);
}

static void watchdog_disarm(void)
{
	atomic_store(&g_watchdog_running, false);
	pthread_join(g_watchdog_thread, NULL);
}

/*
 * Interrupt the blocking readers and writers: the driver's interruptible waits
 * make them return -EINTR, so the harness always terminates cleanly.
 */
static void stop_workers(pthread_t *threads, int n)
{
	unsigned int target = atomic_load(&g_threads_exited) + (unsigned int)n;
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
		"  [warn] %d worker(s) did not stop after the signal storm\n",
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

	fd = open(pa->path, O_WRONLY);
	if (fd < 0) {
		fprintf(stderr, "producer ch%d: open(%s): %s\n", pa->channel,
			pa->path, strerror(errno));
		atomic_fetch_add(&g_write_errors, 1);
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

	printf("\n[1/6] Error paths and boundaries (channel %d)\n", channel);

	snprintf(path, sizeof(path), "/dev/ringbuf%d", channel);
	nbfd = open(path, O_RDWR | O_NONBLOCK);
	if (nbfd < 0) {
		check(false, "open(device, O_NONBLOCK)");
		return;
	}

	ioctl(nbfd, RINGBUF_IOCTL_RESET);

	st = status_or_die(nbfd);
	g_capacity = st.capacity;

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

	printf("\n[2/6] ioctl semantics: CLEAR vs RESET\n");

	snprintf(path, sizeof(path), "/dev/ringbuf%d", channel);
	fd = open(path, O_RDWR | O_NONBLOCK);
	if (fd < 0) {
		check(false, "open(device)");
		return;
	}

	ioctl(fd, RINGBUF_IOCTL_RESET);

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

	ioctl(fd, RINGBUF_IOCTL_CLEAR);
	st = status_or_die(fd);
	counters_ok = st.count == 0 && st.total_written == 4 * REC_SIZE &&
		      st.total_read == 2 * REC_SIZE;
	check(counters_ok,
	      "CLEAR drops buffered data but keeps lifetime counters");

	ioctl(fd, RINGBUF_IOCTL_RESET);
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
	pthread_t producers[PRODUCERS_PER_CHANNEL];
	pthread_t consumer;
	struct producer_arg pargs[PRODUCERS_PER_CHANNEL];
	struct consumer_arg carg = { 0 };
	char path[32];
	int ch, i;
	int ctl;

	printf("\n[3/6] Data integrity: %d channels x %d producers x %u records\n",
	       VERIFY_CHANNELS, PRODUCERS_PER_CHANNEL, g_records_per_producer);

	for (ch = 0; ch < VERIFY_CHANNELS; ch++) {
		struct watchdog wd = { 0 };
		struct ringbuf_status st;
		bool delivered_ok;

		snprintf(path, sizeof(path), "/dev/ringbuf%d", ch);
		ctl = open(path, O_RDWR);
		if (ctl < 0) {
			check(false, "open(device)");
			continue;
		}
		ioctl(ctl, RINGBUF_IOCTL_RESET);

		atomic_store(&g_shutdown, false);
		carg.path = path;
		carg.channel = ch;
		carg.producers = PRODUCERS_PER_CHANNEL;
		carg.rec_size = REC_SIZE;

		pthread_create(&consumer, NULL, verify_consumer_thread, &carg);
		wd.threads[wd.count++] = consumer;

		for (i = 0; i < PRODUCERS_PER_CHANNEL; i++) {
			pargs[i].path = path;
			pargs[i].channel = ch;
			pargs[i].producer = i;
			pargs[i].rec_size = REC_SIZE;
			pargs[i].records = g_records_per_producer;
			pargs[i].seconds = 0.0;
			pargs[i].pace_us = 50;
			pthread_create(&producers[i], NULL, producer_thread,
				       &pargs[i]);
			wd.threads[wd.count++] = producers[i];
		}

		watchdog_arm(&wd, PHASE_TIMEOUT_SECS);

		for (i = 0; i < PRODUCERS_PER_CHANNEL; i++)
			pthread_join(producers[i], NULL);

		wait_until_drained(ctl, 5000);
		stop_workers(&consumer, 1);
		pthread_join(consumer, NULL);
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

	printf("\n[4/6] epoll: EPOLLIN|EPOLLET reader and EPOLLOUT transitions\n");

	snprintf(path, sizeof(path), "/dev/ringbuf%d", EPOLL_CHANNEL);
	fd = open(path, O_RDWR);
	if (fd < 0) {
		check(false, "open(device)");
		return;
	}
	ioctl(fd, RINGBUF_IOCTL_RESET);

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

	pthread_create(&reader, NULL, epoll_reader_thread, &earg);
	wd.threads[wd.count++] = reader;
	pthread_create(&producer, NULL, producer_thread, &parg);
	wd.threads[wd.count++] = producer;

	watchdog_arm(&wd, PHASE_TIMEOUT_SECS);

	pthread_join(producer, NULL);
	wait_until_drained(fd, 5000);

	stop_workers(&reader, 1);
	pthread_join(reader, NULL);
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

		ioctl(fd, RINGBUF_IOCTL_CLEAR);

		/* Non-blocking fill: a non-empty channel cannot stall the test. */
		wfd = open(path, O_WRONLY | O_NONBLOCK);

		epfd = epoll_create1(0);
		memset(&ev, 0, sizeof(ev));
		ev.events = EPOLLOUT;
		ev.data.fd = fd;
		epoll_ctl(epfd, EPOLL_CTL_ADD, fd, &ev);

		nfds = epoll_wait(epfd, events, 4, 500);
		check(nfds == 1 && (events[0].events & EPOLLOUT),
		      "EPOLLOUT reported while the channel has space");

		check(wfd >= 0 && xwrite(wfd, big, g_capacity) ==
					  (ssize_t)g_capacity,
		      "write(capacity) fills the channel for the EPOLLOUT test");

		nfds = epoll_wait(epfd, events, 4, 200);
		check(nfds == 0,
		      "EPOLLOUT withdrawn while the channel is full");

		ioctl(fd, RINGBUF_IOCTL_CLEAR);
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

	printf("\n[5/6] Benchmark: %d producers x %u KiB records for %u s\n",
	       BENCH_PRODUCERS, BENCH_REC_SIZE / 1024, seconds);

	snprintf(path, sizeof(path), "/dev/ringbuf%d", BENCH_CHANNEL);
	ctl = open(path, O_RDWR);
	if (ctl < 0) {
		check(false, "open(device)");
		return;
	}
	ioctl(ctl, RINGBUF_IOCTL_RESET);

	atomic_store(&g_shutdown, false);
	carg.path = path;
	carg.channel = BENCH_CHANNEL;
	carg.producers = BENCH_PRODUCERS;
	carg.rec_size = BENCH_REC_SIZE;

	getrusage(RUSAGE_SELF, &ru0);
	t0 = monotonic_now();

	pthread_create(&consumer, NULL, verify_consumer_thread, &carg);
	wd.threads[wd.count++] = consumer;

	for (i = 0; i < BENCH_PRODUCERS; i++) {
		pargs[i].path = path;
		pargs[i].channel = BENCH_CHANNEL;
		pargs[i].producer = i;
		pargs[i].rec_size = BENCH_REC_SIZE;
		pargs[i].records = 0;
		pargs[i].seconds = (double)seconds;
		pargs[i].pace_us = 0;
		pthread_create(&producers[i], NULL, producer_thread, &pargs[i]);
		wd.threads[wd.count++] = producers[i];
	}

	watchdog_arm(&wd, (double)seconds + 30.0);

	for (i = 0; i < BENCH_PRODUCERS; i++)
		pthread_join(producers[i], NULL);

	wait_until_drained(ctl, 10000);
	t1 = monotonic_now();
	getrusage(RUSAGE_SELF, &ru1);

	stop_workers(&consumer, 1);
	pthread_join(consumer, NULL);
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
	int rc;

	if (!f)
		return errno == EACCES ? -EACCES : -errno;

	rc = fprintf(f, "%s", val);
	if (fclose(f) != 0 || rc < 0)
		return -errno;

	return 0;
}

static void section_sysfs(void)
{
	char path[128];
	char line[256];
	unsigned int lines = 0;
	FILE *f;
	int v;
	int rc;

	printf("\n[6/6] sysfs telemetry and controls\n");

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
	check(rc == 0 && v == 80, "watermark reads back its default (80)");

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
			install_signal_handlers();
			section_selftest();
			printf("\n  selftest: %u run, %u failed\n",
			       g_checks_run, g_checks_failed);
			return g_checks_failed ? EXIT_FAILURE : EXIT_SUCCESS;
		}
		if (!strcmp(argv[i], "--bench-secs") && i + 1 < argc) {
			bench_secs = (unsigned int)strtoul(argv[++i], NULL, 10);
			continue;
		}
		if (!strcmp(argv[i], "--records") && i + 1 < argc) {
			g_records_per_producer =
				(unsigned int)strtoul(argv[++i], NULL, 10);
			if (!g_records_per_producer)
				g_records_per_producer = DEFAULT_RECORDS;
			continue;
		}
		fprintf(stderr, "unknown argument: %s\n", argv[i]);
		print_usage(argv[0]);
		return EXIT_FAILURE;
	}

	install_signal_handlers();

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
			printf("\n[5/6] Benchmark skipped (--bench-secs 0)\n");
		section_sysfs();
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
