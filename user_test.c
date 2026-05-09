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
#include "ringbuf_ioctl.h"

#define DEVICE_PATH "/dev/ringbuf0"
#define NUM_PRODUCERS 2
#define NUM_CONSUMERS 2
#define NUM_MSGS 1000

static volatile bool running = true;
static unsigned long g_written = 0, g_read = 0;
static pthread_mutex_t lock = PTHREAD_MUTEX_INITIALIZER;

void *producer(void *arg) {
    int fd = open(DEVICE_PATH, O_WRONLY);
    if (fd < 0) return NULL;
    char msg[64];
    unsigned long local = 0;
    for (int i = 0; i < NUM_MSGS; i++) {
        int len = snprintf(msg, sizeof(msg), "DATA_%d\n", i);
        if (write(fd, msg, len) > 0) local += len;
        usleep(50);
    }
    pthread_mutex_lock(&lock);
    g_written += local;
    pthread_mutex_unlock(&lock);
    close(fd);
    return NULL;
}

void *consumer(void *arg) {
    int fd = open(DEVICE_PATH, O_RDONLY);
    if (fd < 0) return NULL;
    char buf[128];
    unsigned long local = 0;
    while (running) {
        ssize_t ret = read(fd, buf, sizeof(buf));
        if (ret > 0) local += ret;
        else if (ret < 0 && errno != EAGAIN && errno != EINTR) break;
    }
    pthread_mutex_lock(&lock);
    g_read += local;
    pthread_mutex_unlock(&lock);
    close(fd);
    return NULL;
}

int main(void) {
    printf("Starting multi-threaded ring buffer validation...\n");
    int fd = open(DEVICE_PATH, O_RDWR);
    if (fd < 0) { perror("open"); return 1; }
    ioctl(fd, RINGBUF_IOCTL_RESET);

    pthread_t prods[NUM_PRODUCERS], cons[NUM_CONSUMERS];
    for (int i = 0; i < NUM_CONSUMERS; i++) pthread_create(&cons[i], NULL, consumer, NULL);
    for (int i = 0; i < NUM_PRODUCERS; i++) pthread_create(&prods[i], NULL, producer, NULL);

    for (int i = 0; i < NUM_PRODUCERS; i++) pthread_join(prods[i], NULL);
    usleep(200000);
    running = false;
    for (int i = 0; i < NUM_CONSUMERS; i++) pthread_join(cons[i], NULL);

    struct ringbuf_status status;
    ioctl(fd, RINGBUF_IOCTL_GET_STATUS, &status);
    printf("Produced: %lu bytes, Consumed: %lu bytes, In buffer: %zu bytes\n",
           g_written, g_read, status.count);
    close(fd);
    return 0;
}
