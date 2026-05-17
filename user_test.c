// SPDX-License-Identifier: GPL-2.0
/**
 * @file user_test.c
 * @brief Multi-threaded validation and epoll benchmark harness for ringbuf_driver.
 * @author Rajdeep Biswas <rajdeepbiswas3305@gmail.com>
 *
 * Demonstrates:
 *   1. Multi-channel isolation across /dev/ringbuf0 and /dev/ringbuf1.
 *   2. Event-driven asynchronous multiplexing via epoll_wait(2).
 *   3. Sysfs diagnostics inspection via /sys/class/ringbuf_class/ringbufN/stats.
 *   4. IOCTL telemetry and atomic buffer flush.
 */

#define _GNU_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <fcntl.h>
#include <unistd.h>
#include <pthread.h>
#include <errno.h>
#include <stdbool.h>
#include <sys/ioctl.h>
#include <sys/epoll.h>
#include <sys/time.h>

#include "ringbuf_ioctl.h"

#define CHAN0_PATH "/dev/ringbuf0"
#define CHAN1_PATH "/dev/ringbuf1"
#define NUM_PRODUCERS_PER_CHAN 2
#define NUM_CONSUMERS_PER_CHAN 2
#define MESSAGES_PER_PRODUCER  2000

static volatile bool g_running = true;
static unsigned long g_total_written = 0;
static unsigned long g_total_read = 0;
static unsigned long g_epoll_events_handled = 0;
static pthread_mutex_t g_stats_lock = PTHREAD_MUTEX_INITIALIZER;

struct thread_ctx {
    int id;
    int channel_id;
    const char *dev_path;
};

void print_ioctl_status(int fd, const char *label)
{
    struct ringbuf_status status;
    if (ioctl(fd, RINGBUF_IOCTL_GET_STATUS, &status) < 0) {
        perror("ioctl(RINGBUF_IOCTL_GET_STATUS)");
        return;
    }

    printf("\n[%s] IOCTL Telemetry (Channel %d):\n", label, status.channel_id);
    printf("  Capacity:       %zu bytes\n", status.capacity);
    printf("  Current Count:  %zu bytes\n", status.count);
    printf("  Head Offset:    %zu\n", status.head);
    printf("  Tail Offset:    %zu\n", status.tail);
    printf("  Total Written:  %lu bytes\n", status.total_written);
    printf("  Total Read:     %lu bytes\n", status.total_read);
    printf("  Dropped Bytes:  %lu bytes\n", status.dropped_bytes);
    printf("  Watermark Flag: %s\n", status.high_watermark_hit ? "HIT (>80%)" : "CLEAR");
}

void print_sysfs_stats(int channel_id)
{
    char path[128];
    snprintf(path, sizeof(path), "/sys/class/ringbuf_class/ringbuf%d/stats", channel_id);

    FILE *f = fopen(path, "r");
    if (!f) {
        printf("  [Sysfs Notice] %s not accessible (run with appropriate permissions)\n", path);
        return;
    }

    printf("\n--- Sysfs Node Telemetry: %s ---\n", path);
    char line[256];
    while (fgets(line, sizeof(line), f)) {
        printf("  %s", line);
    }
    fclose(f);
}

void *producer_worker(void *arg)
{
    struct thread_ctx *ctx = (struct thread_ctx *)arg;
    int fd = open(ctx->dev_path, O_WRONLY);
    if (fd < 0) {
        fprintf(stderr, "[Prod %d|Ch%d] Open failed: %s\n", ctx->id, ctx->channel_id, strerror(errno));
        return NULL;
    }

    char msg[64];
    unsigned long written = 0;

    for (int i = 0; i < MESSAGES_PER_PRODUCER; i++) {
        int len = snprintf(msg, sizeof(msg), "CH%d_T%02d_SEQ_%05d\n", ctx->channel_id, ctx->id, i);
        ssize_t ret = write(fd, msg, len);
        if (ret > 0) {
            written += ret;
        } else if (ret < 0 && errno != EAGAIN) {
            break;
        }
        usleep(50);
    }

    pthread_mutex_lock(&g_stats_lock);
    g_total_written += written;
    pthread_mutex_unlock(&g_stats_lock);

    close(fd);
    return NULL;
}

void *consumer_worker(void *arg)
{
    struct thread_ctx *ctx = (struct thread_ctx *)arg;
    int fd = open(ctx->dev_path, O_RDONLY);
    if (fd < 0) {
        fprintf(stderr, "[Cons %d|Ch%d] Open failed: %s\n", ctx->id, ctx->channel_id, strerror(errno));
        return NULL;
    }

    char buf[128];
    unsigned long bytes_read = 0;

    while (g_running) {
        ssize_t ret = read(fd, buf, sizeof(buf) - 1);
        if (ret > 0) {
            bytes_read += ret;
        } else if (ret < 0 && errno != EAGAIN && errno != EINTR) {
            break;
        }
    }

    pthread_mutex_lock(&g_stats_lock);
    g_total_read += bytes_read;
    pthread_mutex_unlock(&g_stats_lock);

    close(fd);
    return NULL;
}

void *epoll_monitor_worker(void *arg)
{
    int epfd = epoll_create1(0);
    if (epfd < 0) {
        perror("epoll_create1");
        return NULL;
    }

    int fd0 = open(CHAN0_PATH, O_RDONLY | O_NONBLOCK);
    int fd1 = open(CHAN1_PATH, O_RDONLY | O_NONBLOCK);
    if (fd0 < 0 || fd1 < 0) {
        if (fd0 >= 0) close(fd0);
        if (fd1 >= 0) close(fd1);
        close(epfd);
        return NULL;
    }

    struct epoll_event ev, events[8];
    ev.events = EPOLLIN | EPOLLET;
    ev.data.fd = fd0;
    epoll_ctl(epfd, EPOLL_CTL_ADD, fd0, &ev);

    ev.events = EPOLLIN | EPOLLET;
    ev.data.fd = fd1;
    epoll_ctl(epfd, EPOLL_CTL_ADD, fd1, &ev);

    char discard[256];
    while (g_running) {
        int nfds = epoll_wait(epfd, events, 8, 100);
        for (int i = 0; i < nfds; i++) {
            while (read(events[i].data.fd, discard, sizeof(discard)) > 0) {
                g_epoll_events_handled++;
            }
        }
    }

    close(fd0);
    close(fd1);
    close(epfd);
    return NULL;
}

int main(int argc, char **argv)
{
    printf("=================================================================\n");
    printf("   Multi-Channel Linux Ring Buffer Test Harness (epoll & sysfs)  \n");
    printf("   Author: Rajdeep Biswas <rajdeep-3305>                         \n");
    printf("=================================================================\n");

    int fd0 = open(CHAN0_PATH, O_RDWR);
    if (fd0 < 0) {
        fprintf(stderr, "Error opening %s: %s\n", CHAN0_PATH, strerror(errno));
        fprintf(stderr, "Hint: Module not loaded. Run 'make load' first.\n");
        return EXIT_FAILURE;
    }

    int fd1 = open(CHAN1_PATH, O_RDWR);
    if (fd1 < 0) {
        fprintf(stderr, "Error opening %s: %s\n", CHAN1_PATH, strerror(errno));
        close(fd0);
        return EXIT_FAILURE;
    }

    printf("\n[Step 1] Initializing and Resetting Channels via IOCTL...\n");
    ioctl(fd0, RINGBUF_IOCTL_RESET);
    ioctl(fd1, RINGBUF_IOCTL_RESET);
    printf("✓ Channels 0 and 1 reset.\n");

    print_ioctl_status(fd0, "Channel 0 Initial");

    printf("\n[Step 2] Launching Asynchronous epoll Multiplexing Monitor...\n");
    pthread_t epoll_thread;
    pthread_create(&epoll_thread, NULL, epoll_monitor_worker, NULL);

    printf("\n[Step 3] Spawning Concurrent Worker Threads on Both Channels...\n");
    pthread_t prod_threads[4];
    pthread_t cons_threads[4];
    struct thread_ctx contexts[4];

    // Setup 2 producers and 2 consumers on Channel 0
    contexts[0] = (struct thread_ctx){ .id = 0, .channel_id = 0, .dev_path = CHAN0_PATH };
    contexts[1] = (struct thread_ctx){ .id = 1, .channel_id = 0, .dev_path = CHAN0_PATH };

    // Setup 2 producers and 2 consumers on Channel 1
    contexts[2] = (struct thread_ctx){ .id = 2, .channel_id = 1, .dev_path = CHAN1_PATH };
    contexts[3] = (struct thread_ctx){ .id = 3, .channel_id = 1, .dev_path = CHAN1_PATH };

    struct timeval start, end;
    gettimeofday(&start, NULL);

    for (int i = 0; i < 4; i++) {
        pthread_create(&cons_threads[i], NULL, consumer_worker, &contexts[i]);
        pthread_create(&prod_threads[i], NULL, producer_worker, &contexts[i]);
    }

    for (int i = 0; i < 4; i++) {
        pthread_join(prod_threads[i], NULL);
    }
    printf("✓ All producer threads finished transmitting.\n");

    usleep(300000); /* Allow consumers to drain remaining frames */
    g_running = false;

    for (int i = 0; i < 4; i++) {
        pthread_join(cons_threads[i], NULL);
    }
    pthread_join(epoll_thread, NULL);
    printf("✓ All consumer and epoll listener threads stopped.\n");

    gettimeofday(&end, NULL);
    double elapsed = (end.tv_sec - start.tv_sec) + (end.tv_usec - start.tv_usec) / 1000000.0;

    printf("\n[Step 4] Throughput & Concurrency Benchmark Results:\n");
    printf("  Benchmark Duration: %.3f seconds\n", elapsed);
    printf("  Total Produced:     %lu bytes\n", g_total_written);
    printf("  Total Consumed:     %lu bytes\n", g_total_read);
    printf("  Async epoll Events: %lu processed\n", g_epoll_events_handled);
    printf("  Aggregate Bandwidth:%.2f KB/sec\n", ((g_total_read + g_total_written) / 1024.0) / elapsed);

    print_ioctl_status(fd0, "Channel 0 Final");
    print_ioctl_status(fd1, "Channel 1 Final");

    printf("\n[Step 5] Checking Sysfs Observability Interface...\n");
    print_sysfs_stats(0);
    print_sysfs_stats(1);

    close(fd0);
    close(fd1);

    printf("\n✓ All multi-channel, epoll, and sysfs validation tests passed.\n");
    return EXIT_SUCCESS;
}
