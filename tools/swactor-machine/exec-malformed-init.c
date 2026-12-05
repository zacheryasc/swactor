/* Disposable fixture: the readiness probe matches the environment and the
 * init answers a valid v1 Ready, but its first Exec response is unframeable
 * control. Never starts a command. */
#include <errno.h>
#include <poll.h>
#include <stdio.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

#ifdef SPLIT_READY_REPLY
static int read_exact(int fd, unsigned char *p, size_t n) {
    while (n) {
        ssize_t k = read(fd, p, n);
        if (k < 0 && errno == EINTR) continue;
        if (k <= 0) return -1;
        p += k;
        n -= (size_t)k;
    }
    return 0;
}

/* One init frame: u16 LE length (total - 2), version, tag, payload. */
static int write_init(unsigned char tag, const unsigned char *payload, size_t size) {
    unsigned char frame[5 + 64];
    if (size > 64) return -1;
    size_t total = 5 + size;
    frame[0] = (unsigned char)((total - 2) & 0xff);
    frame[1] = (unsigned char)((total - 2) >> 8);
    frame[2] = 1;
    frame[3] = 0;
    frame[4] = tag;
    memcpy(frame + 5, payload, size);
    return fwrite(frame, 1, total, stdout) == total && fflush(stdout) == 0 ? 0 : -1;
}

/* Read one supervisor frame and copy its 40-byte command identity. */
static int read_exec(unsigned char *command) {
    unsigned char prefix[2];
    if (read_exact(0, prefix, 2)) return -1;
    size_t len = (size_t)prefix[0] | (size_t)prefix[1] << 8;
    if (len < 3 + 40 || len > 3 + 1024) return -1;
    unsigned char frame[2 + 3 + 1024];
    memcpy(frame, prefix, 2);
    if (read_exact(0, frame + 2, len)) return -1;
    if (frame[2] != 1 || frame[3] != 0 || frame[4] != 2) return -1;
    memcpy(command, frame + 5, 40);
    return 0;
}
#endif

int main(int argc, char **argv) {
    if (argc == 2 && strcmp(argv[1], "--probe") == 0)
        return puts("swactor-sandbox-ready-v1") == EOF;
    /* v1 Hello is the 5-byte header followed by the 32-byte setup identity. */
    unsigned char hello[37];
    if (fread(hello, 1, sizeof(hello), stdin) != sizeof(hello) ||
        memcmp(hello, (const unsigned char[]){35, 0, 1, 0, 1}, 5) != 0) return 1;
    hello[4] = 0x81; /* Ready, echoing the received identity. */
#ifdef SPLIT_READY_REPLY
    /* Ready plus every replay byte except the last two. The suffix waits for
     * the supervisor's Exec, then one valid command response follows the
     * completed replay. Dropping the retained prefix desynchronises framing
     * and cannot produce exit 7. */
    unsigned char first[2 * sizeof(hello) - 2];
    memcpy(first, hello, sizeof(hello));
    memcpy(first + sizeof(hello), hello, sizeof(hello) - 2);
    if (fwrite(first, 1, sizeof(first), stdout) != sizeof(first) || fflush(stdout)) return 1;
    unsigned char command[40];
    if (read_exec(command)) return 2;
    if (fwrite(hello + sizeof(hello) - 2, 1, 2, stdout) != 2 || fflush(stdout)) return 3;
    if (write_init(0x82, command, sizeof(command))) return 4;
    unsigned char finished[sizeof(command) + 2];
    memcpy(finished, command, sizeof(command));
    finished[sizeof(command)] = 1;     /* Exit::Code */
    finished[sizeof(command) + 1] = 7;
    if (write_init(0x85, finished, sizeof(finished))) return 5;
    for (;;) pause();
#elif defined(EXEC_GATED)
    /* Ready plus every replay byte except the last two. The suffix waits for
     * the supervisor's Exec, so startup must complete on the first Ready while
     * the replay is still incomplete. Finishing the replay then keeps framing
     * for the unframeable control that follows. */
    unsigned char first[2 * sizeof(hello) - 2];
    memcpy(first, hello, sizeof(hello));
    memcpy(first + sizeof(hello), hello, sizeof(hello) - 2);
    if (fwrite(first, 1, sizeof(first), stdout) != sizeof(first) || fflush(stdout)) return 1;
    unsigned char exec[4096];
    if (read(STDIN_FILENO, exec, sizeof(exec)) <= 0) return 1;
    unsigned char tail[2 + 4];
    memcpy(tail, hello + sizeof(hello) - 2, 2);
    memcpy(tail + 2, (const unsigned char[]){0xff, 0xff, 0x01, 0x02}, 4);
    if (fwrite(tail, 1, sizeof(tail), stdout) != sizeof(tail) || fflush(stdout)) return 1;
#else
    /* Ready, then a duplicate whose two-byte length prefix ends the first
     * write. The remaining 35 bytes arrive in a second write, so the replay
     * straddles the handoff from startup to Exec. A replay is not stray
     * output under either split. */
    unsigned char split[sizeof(hello) + 2];
    memcpy(split, hello, sizeof(hello));
    memcpy(split + sizeof(hello), hello, 2);
    if (fwrite(split, 1, sizeof(split), stdout) != sizeof(split) || fflush(stdout)) return 1;
    const struct timespec settle = {.tv_nsec = 20000000};
    nanosleep(&settle, NULL);
    if (fwrite(hello + 2, 1, sizeof(hello) - 2, stdout) != sizeof(hello) - 2 || fflush(stdout)) return 1;
    /* Wait for the supervisor's Exec frame, repeat Ready across the read
     * boundary, then answer with a 0xffff length prefix, which cannot be any
     * legal control frame. */
    unsigned char exec[4096];
    if (read(STDIN_FILENO, exec, sizeof(exec)) <= 0) return 1;
    static const unsigned char bad[4] = {0xff, 0xff, 0x01, 0x02};
    unsigned char tail[sizeof(hello) + sizeof(bad)];
    memcpy(tail, hello, sizeof(hello));
    memcpy(tail + sizeof(hello), bad, sizeof(bad));
    if (fwrite(tail, 1, sizeof(tail), stdout) != sizeof(tail) || fflush(stdout)) return 1;
#endif
    for (;;) pause();
}
