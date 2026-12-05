#define _GNU_SOURCE
#include <errno.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <time.h>
#include <unistd.h>

#define MIB (1024u * 1024u)
#define WATCHDOG_SECS 75
#define MAX_FORK_ATTEMPTS 48

static _Noreturn void fail(const char *operation) {
    perror(operation);
    _exit(1);
}

static void flush(void) {
    if (fflush(stdout) == EOF)
        fail("report probe status");
}

static void ready(void) {
    printf("ready %ld\n", (long)getpid());
    flush();
}

static void wait_release(const char *path) {
    const struct timespec interval = {.tv_nsec = 5000000};
    while (access(path, F_OK) < 0) {
        if (errno != ENOENT)
            fail(path);
        if (nanosleep(&interval, NULL) < 0 && errno != EINTR)
            fail("nanosleep");
    }
}

static _Noreturn void park(void) {
    for (;;)
        pause();
}

static void *park_thread(void *unused) {
    (void)unused;
    park();
}

static void sentinel(void) {
    const char *const barriers[] = {
        "/work/limit-oom-survived",
        "/work/limit-pids-cancel-survived",
        "/work/limit-pids-stop-survived",
    };
    ready();
    for (size_t i = 0; i < sizeof(barriers) / sizeof(barriers[0]); i++) {
        wait_release(barriers[i]);
        puts("alive");
        flush();
    }
    wait_release("/work/limit-finish");
}

static int oom(void) {
    const size_t warmup = 8 * MIB, demand = 48 * MIB;
    long page_size = sysconf(_SC_PAGESIZE);
    if (page_size <= 0)
        fail("page size");
    volatile unsigned char *pages = mmap(NULL, demand, PROT_READ | PROT_WRITE,
                                        MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    if (pages == MAP_FAILED)
        fail("mmap");
    for (size_t at = 0; at < warmup; at += (size_t)page_size)
        pages[at] = 1;
    ready();
    wait_release("/work/limit-oom");
    for (size_t at = warmup; at < demand; at += (size_t)page_size)
        pages[at] = 1;
    fputs("all 48 MiB touched without a leaf OOM\n", stderr);
    return 2;
}

static _Noreturn void pressure_branch(const char *release) {
    alarm(WATCHDOG_SECS);
    wait_release(release);
    for (unsigned int children = 0; children < MAX_FORK_ATTEMPTS; children++) {
        pid_t child = fork();
        if (child == 0) {
            alarm(WATCHDOG_SECS);
            park();
        }
        if (child < 0) {
            if (errno != EAGAIN || children == 0)
                fail("fork before reaching the leaf PID limit");
            printf("eagain %ld %u\n", (long)getpid(), children);
            flush();
            park();
        }
    }
    fputs("no EAGAIN within the bounded fork demand\n", stderr);
    _exit(2);
}

static _Noreturn void pids(const char *release) {
    // Fork before adding a thread; the separate branch is the only task
    // creating grandchildren and needs no post-fork multithreaded state.
    pid_t branch = fork();
    if (branch < 0)
        fail("fork branch");
    if (branch == 0)
        pressure_branch(release);
    pthread_t thread;
    int error = pthread_create(&thread, NULL, park_thread, NULL);
    if (error) {
        errno = error;
        fail("pthread_create");
    }
    ready();
    park();
}

int main(int argc, char **argv) {
    if (argc != 2)
        return 2;
    alarm(WATCHDOG_SECS);
    if (!strcmp(argv[1], "sentinel")) {
        sentinel();
        return 0;
    }
    if (!strcmp(argv[1], "ping")) {
        puts("alive");
        return 0;
    }
    if (!strcmp(argv[1], "oom"))
        return oom();
    if (!strcmp(argv[1], "pids-cancel"))
        pids("/work/limit-pids-cancel");
    if (!strcmp(argv[1], "pids-stop"))
        pids("/work/limit-pids-stop");
    return 2;
}
