#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <poll.h>
#include <pthread.h>
#include <sched.h>
#include <signal.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/ioctl.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

static void fail(const char *operation) {
    perror(operation);
    _exit(111);
}

static void mark(const char *path, const char *bytes, size_t size);

static void write_bytes(int fd, const void *bytes, size_t size, const char **blocked) {
    const unsigned char *cursor = bytes;
    while (size) {
        ssize_t sent = write(fd, cursor, size);
        if (sent < 0 && errno == EINTR)
            continue;
        if (sent < 0 && errno == EAGAIN && blocked) {
            struct pollfd writer = {.fd = fd, .events = POLLOUT};
            int ready = poll(&writer, 1, *blocked ? 50 : -1);
            if (ready < 0 && errno == EINTR)
                continue;
            if (ready < 0)
                fail("poll writer");
            if (!ready && *blocked) {
                mark(*blocked, "!\n", 2);
                *blocked = NULL;
            }
            continue;
        }
        if (sent <= 0)
            fail("write");
        cursor += sent;
        size -= (size_t)sent;
    }
}

static void send_bytes(int fd, const void *bytes, size_t size) {
    write_bytes(fd, bytes, size, NULL);
}

static void pattern(int fd, size_t size, unsigned int seed, const char *blocked, atomic_size_t *written) {
    // A plausible version-1 ExecStarted header and body inside raw command output.
    static const unsigned char prefix[45] = {
        [0] = 43, [2] = 1, [4] = 0x82, [5] = 0xff,
        [21] = 1, [29] = 1, [37] = 1,
    };
    const char **watch = NULL;
    if (blocked) {
        int flags = fcntl(fd, F_GETFL);
        if (flags < 0 || fcntl(fd, F_SETFL, flags | O_NONBLOCK) < 0)
            fail("make writer nonblocking");
        watch = &blocked;
    }
    // Whole pipe pages under pressure, including the prefix in the first
    // write so it cannot leave unusable space in the first page.
    unsigned char bytes[4096];
    for (size_t offset = 0; offset < size + sizeof(prefix);) {
        size_t count = size + sizeof(prefix) - offset;
        if (count > sizeof(bytes))
            count = sizeof(bytes);
        for (size_t i = 0; i < count; ++i) {
            size_t index = offset + i;
            bytes[i] = index < sizeof(prefix) ? prefix[index]
                : (unsigned char)((index - sizeof(prefix)) * 29 + seed);
        }
        write_bytes(fd, bytes, count, watch);
        offset += count;
        if (written)
            atomic_store_explicit(written, offset, memory_order_relaxed);
    }
}

static void mark(const char *path, const char *bytes, size_t size) {
    int fd = open(path, O_WRONLY | O_CREAT | O_EXCL, 0600);
    if (fd < 0)
        fail("open marker");
    send_bytes(fd, bytes, size);
    if (close(fd))
        fail("close marker");
}

static void sleep_ns(long nanoseconds) {
    const struct timespec interval = {.tv_nsec = nanoseconds};
    if (nanosleep(&interval, NULL) < 0 && errno != EINTR)
        fail("nanosleep");
}

static void poll_tick(void) {
    sleep_ns(5000000);
}

static void wait_release(const char *path) {
    while (access(path, F_OK) < 0) {
        if (errno != ENOENT)
            fail("release barrier");
        poll_tick();
    }
}

static void hold(void) {
    for (;;)
        pause();
}

enum child_mode { ORDINARY, DETACHED, REPORT_TERM, RETAIN_PIPE, PACE_PIPE };

static pid_t child(enum child_mode mode) {
    int ready[2];
    if (pipe(ready) < 0)
        fail("pipe");
    pid_t pid = fork();
    if (pid < 0)
        fail("fork");
    if (!pid) {
        close(ready[0]);
        if (mode == DETACHED && setsid() < 0)
            fail("setsid");
        sigset_t term;
        if (mode == REPORT_TERM &&
            (sigemptyset(&term) || sigaddset(&term, SIGTERM) || sigprocmask(SIG_BLOCK, &term, NULL)))
            fail("block SIGTERM");
        close(STDIN_FILENO);
        if (mode != RETAIN_PIPE)
            close(STDOUT_FILENO);
        if (mode != PACE_PIPE)
            close(STDERR_FILENO);
        send_bytes(ready[1], "!", 1);
        close(ready[1]);
        if (mode == PACE_PIPE) {
            while (getppid() != 1)
                poll_tick();
            // Low enough volume for live forwarding, long enough that a
            // successful exit cannot be mistaken for the drain timeout.
            const unsigned char tick = 0xd3;
            for (unsigned int i = 0; i < 3500; ++i) {
                send_bytes(STDERR_FILENO, &tick, 1);
                sleep_ns(1000000);
            }
            mark("/work/paced-pipe-fallback", "!\n", 2);
            _exit(0);
        }
        if (mode == REPORT_TERM) {
            int signal;
            if (sigwait(&term, &signal) || signal != SIGTERM)
                _exit(120);
            mark("/work/disconnect-term", "!\n", 2);
        }
        hold();
    }
    close(ready[1]);
    char marker;
    if (read(ready[0], &marker, 1) != 1 || marker != '!')
        fail("child readiness");
    close(ready[0]);
    return pid;
}

struct large_stream {
    int fd;
    atomic_size_t written;
};

static void *large_writer(void *arg) {
    struct large_stream *stream = arg;
    if (stream->fd == STDOUT_FILENO)
        pattern(stream->fd, 2 * 1024 * 1024 + 19, 3, "/work/large-stdout-blocked", &stream->written);
    else
        pattern(stream->fd, 2 * 1024 * 1024 + 31, 193, "/work/large-stderr-blocked", &stream->written);
    return NULL;
}

static void sample_large_pipes(const struct large_stream *streams) {
    int out_used, err_used;
    int out_cap = fcntl(STDOUT_FILENO, F_GETPIPE_SZ);
    int err_cap = fcntl(STDERR_FILENO, F_GETPIPE_SZ);
    if (out_cap < 0 || err_cap < 0 ||
        ioctl(STDOUT_FILENO, FIONREAD, &out_used) < 0 ||
        ioctl(STDERR_FILENO, FIONREAD, &err_used) < 0)
        fail("sample large output pipes");
    char text[64];
    int length = snprintf(text, sizeof(text), "%d %d %zu %d %d %zu\n",
        out_used, out_cap, atomic_load_explicit(&streams[0].written, memory_order_relaxed),
        err_used, err_cap, atomic_load_explicit(&streams[1].written, memory_order_relaxed));
    if (length < 0 || (size_t)length >= sizeof(text))
        _exit(112);
    mark("/work/large-pipe-sample", text, (size_t)length);
}

static int large(void) {
    pid_t pid = fork();
    if (pid < 0)
        fail("fork writer");
    if (pid)
        return 7;
    // Exercise backpressure while the leader is gone, not just while a
    // foreground command is running. Both pipes remain held by this writer.
    while (getppid() != 1)
        poll_tick();
    struct large_stream streams[] = {{.fd = STDOUT_FILENO}, {.fd = STDERR_FILENO}};
    pthread_t writers[2];
    for (size_t i = 0; i < 2; ++i)
        if (pthread_create(&writers[i], NULL, large_writer, &streams[i]))
            _exit(113);
    wait_release("/work/large-sample");
    sample_large_pipes(streams);
    for (size_t i = 0; i < 2; ++i)
        if (pthread_join(writers[i], NULL))
            _exit(114);
    mark("/work/large-written", "!\n", 2);
    _exit(0);
}

static void affinity_marker(const char *path) {
    cpu_set_t cpus;
    if (sched_getaffinity(0, sizeof(cpus), &cpus))
        fail("sched_getaffinity");
    char text[64];
    int used = 0;
    for (int cpu = 0; cpu < CPU_SETSIZE; ++cpu) {
        if (!CPU_ISSET(cpu, &cpus))
            continue;
        int count = snprintf(text + used, sizeof(text) - (size_t)used,
                             "%s%d", used ? "," : "", cpu);
        if (count < 0 || (size_t)count >= sizeof(text) - (size_t)used - 1)
            exit(122);
        used += count;
    }
    text[used++] = '\n';
    mark(path, text, (size_t)used);
}

static void *affinity_thread(void *unused) {
    (void)unused;
    affinity_marker("/work/affinity-thread");
    wait_release("/work/affinity-release");
    return NULL;
}

static int affinity(void) {
    pid_t nested = fork();
    if (nested < 0)
        fail("fork affinity descendant");
    if (!nested) {
        affinity_marker("/work/affinity-child");
        wait_release("/work/affinity-release");
        _exit(0);
    }
    pthread_t thread;
    if (pthread_create(&thread, NULL, affinity_thread, NULL))
        return 123;
    affinity_marker("/work/affinity-leader");
    wait_release("/work/affinity-release");
    int status;
    if (pthread_join(thread, NULL) || waitpid(nested, &status, 0) != nested)
        return 124;
    return WIFEXITED(status) && WEXITSTATUS(status) == 0 ? 0 : 125;
}

int main(int argc, char **argv) {
    if (argc < 2 || strcmp(argv[0], "/exec-probe"))
        return 112;
    if (!strcmp(argv[1], "affinity"))
        return affinity();
    if (!strcmp(argv[1], "binary")) {
        if (argc != 4 || strcmp(argv[2], "$(not a command); * ' \" \\ \n") || *argv[3])
            return 113;
        struct stat input, null;
        char byte;
        if (fstat(STDIN_FILENO, &input) || stat("/dev/null", &null) ||
            !S_ISCHR(input.st_mode) || input.st_rdev != null.st_rdev ||
            read(STDIN_FILENO, &byte, 1) != 0)
            return 114;
        pattern(STDOUT_FILENO, 10019, 7, NULL, NULL);
        pattern(STDERR_FILENO, 6031, 201, NULL, NULL);
        return 7;
    }
    if (!strcmp(argv[1], "127"))
        return 127;
    if (!strcmp(argv[1], "signal")) {
        raise(SIGTERM);
        return 115;
    }
    if (!strcmp(argv[1], "exec-errno")) {
        char *empty_env[] = {NULL};
        char missing[] = "/missing-exec";
        char text[] = "/exec-text";
        char *args[] = {missing, NULL};
        if (execve(missing, args, empty_env) != -1 || errno != ENOENT)
            return 118;
        args[0] = text;
        if (execve(text, args, empty_env) != -1 || errno != ENOEXEC)
            return 119;
        return 0;
    }
    if (!strcmp(argv[1], "record")) {
        int fd = open("/work/exec-count", O_WRONLY | O_CREAT | O_APPEND, 0600);
        if (fd < 0)
            fail("open exec-count");
        send_bytes(fd, "x", 1);
        if (close(fd))
            fail("close exec-count");
        return 0;
    }
    if (!strcmp(argv[1], "children")) {
        pid_t ordinary = child(ORDINARY);
        pid_t detached = child(DETACHED);
        char line[64];
        int len = snprintf(line, sizeof(line), "%ld %ld\n", (long)ordinary, (long)detached);
        send_bytes(STDOUT_FILENO, line, (size_t)len);
        hold();
    }
    if (!strcmp(argv[1], "check-children") && argc == 4) {
        pid_t ordinary = (pid_t)atoi(argv[2]);
        pid_t detached = (pid_t)atoi(argv[3]);
        if (ordinary <= 1 || detached <= 1 || kill(ordinary, 0) != -1 || errno != ESRCH || kill(detached, 0))
            return 116;
        return 0;
    }
    if (!strcmp(argv[1], "check-absent") && argc == 3) {
        pid_t pid = (pid_t)atoi(argv[2]);
        return (pid > 1 && kill(pid, 0) == -1 && errno == ESRCH) ? 0 : 121;
    }
    if (!strcmp(argv[1], "large"))
        return large();
    if (!strcmp(argv[1], "disconnect")) {
        pid_t ordinary = child(REPORT_TERM);
        pid_t detached = child(DETACHED);
        char line[64];
        int len = snprintf(line, sizeof(line), "%ld %ld\n", (long)ordinary, (long)detached);
        mark("/work/disconnect-ready", line, (size_t)len);
        pattern(STDOUT_FILENO, 2 * 1024 * 1024 + 19, 3, "/work/disconnect-blocked", NULL);
        mark("/work/disconnect-written", "!\n", 2);
        hold();
    }
    if (!strcmp(argv[1], "quiet")) {
        mark("/work/quiet-ready", "!\n", 2);
        wait_release("/work/quiet-release");
        return 23;
    }
    if (!strcmp(argv[1], "early-eof")) {
        close(STDOUT_FILENO);
        close(STDERR_FILENO);
        mark("/work/early-eof-ready", "!\n", 2);
        wait_release("/work/early-eof-release");
        return 24;
    }
    if (!strcmp(argv[1], "inherited") || !strcmp(argv[1], "paced-pipe")) {
        int paced = !strcmp(argv[1], "paced-pipe");
        pid_t holder = child(paced ? PACE_PIPE : RETAIN_PIPE);
        char line[32];
        int len = snprintf(line, sizeof(line), "%ld\n", (long)holder);
        mark(paced ? "/work/paced-pipe-ready" : "/work/inherited-ready", line, (size_t)len);
        send_bytes(STDOUT_FILENO, line, (size_t)len);
        return 0;
    }
    if (!strcmp(argv[1], "hold")) {
        send_bytes(STDOUT_FILENO, "in-flight\n", 10);
        hold();
    }
    return 117;
}
