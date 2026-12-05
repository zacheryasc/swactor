/* Disposable browser VM only. Keep one HTTP request per connection so the
 * controller can cut one selected Create reply without changing the operator. */
#define _GNU_SOURCE
#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <poll.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <sys/socket.h>
#include <unistd.h>

#define HEAD_MAX 16384
#define ARM_FILE "/run/swactor-browser-drop-create"

static ssize_t read_some(int fd, char *bytes, size_t size) {
    ssize_t n;
    do { n = read(fd, bytes, size); } while (n < 0 && errno == EINTR);
    return n;
}

static int send_all(int fd, const char *bytes, size_t size) {
    while (size) {
        ssize_t n = write(fd, bytes, size);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) return -1;
        bytes += n;
        size -= (size_t)n;
    }
    return 0;
}

static size_t head_length(const char *bytes, size_t size) {
    const char *end = memmem(bytes, size, "\r\n\r\n", 4);
    return end ? (size_t)(end - bytes) + 4 : 0;
}

static int claim_cut(const char *request, size_t head, char node[65]) {
    static const char prefix[] = "POST /api/switchboard/machine/members/";
    static const char suffix[] = "/instances HTTP/1.1\r\n";
    const size_t start = sizeof(prefix) - 1;
    if (head < start + 64 + sizeof(suffix) - 1 || memcmp(request, prefix, start) ||
        memcmp(request + start + 64, suffix, sizeof(suffix) - 1)) return 0;

    int arm = open(ARM_FILE, O_RDONLY | O_CLOEXEC);
    if (arm < 0) return 0;
    ssize_t n = read_some(arm, node, 65);
    close(arm);
    if (n != 64 || memcmp(node, request + start, 64) || unlink(ARM_FILE) < 0) return 0;
    node[64] = '\0';
    return 1;
}

static int send_request(int peer, const char *bytes, size_t head, size_t size) {
    const char *end = bytes + head - 2;
    for (const char *line = bytes; line < end;) {
        const char *newline = memmem(line, (size_t)(end - line), "\r\n", 2);
        if (!newline) return -1;
        const char *next = newline + 2;
        if ((newline - line < 11 || strncasecmp(line, "Connection:", 11)) &&
            send_all(peer, line, (size_t)(next - line)) < 0) return -1;
        line = next;
    }
    static const char close_header[] = "Connection: close\r\n\r\n";
    if (send_all(peer, close_header, sizeof(close_header) - 1) < 0) return -1;
    return send_all(peer, bytes + head, size - head);
}

static int bridge(int peer, char bytes[HEAD_MAX], int cut, const char *node) {
    struct pollfd sockets[] = {{STDIN_FILENO, POLLIN, 0}, {peer, POLLIN, 0}};
    size_t used = 0;
    for (;;) {
        if (poll(sockets, 2, -1) < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        if (sockets[1].revents) {
            ssize_t n = read_some(peer, bytes + used, HEAD_MAX - used);
            if (n <= 0) return n < 0 ? -1 : 0;
            used += (size_t)n;
            size_t head = cut ? head_length(bytes, used) : 0;
            if (cut && !head) {
                if (used == HEAD_MAX) return -1;
            } else {
                if (cut && head >= 13 && !memcmp(bytes, "HTTP/1.1 202 ", 13)) {
                    // Preserve real response headers and their nonzero content
                    // length. The browser sees a response with a lost JSON body.
                    fprintf(stderr, "RESOURCES_BROWSER_DROP_CREATE status=202 node=%s\n", node);
                    return send_all(STDOUT_FILENO, bytes, head);
                }
                cut = 0;
                if (send_all(STDOUT_FILENO, bytes, used) < 0) return 0;
                used = 0;
            }
        }
        if (sockets[0].revents) {
            char input[4096];
            ssize_t n = read_some(STDIN_FILENO, input, sizeof(input));
            // Closing the browser side (including Exec cancellation) closes
            // the real upstream connection, not just this proxy's read path.
            if (n <= 0 || send_all(peer, input, (size_t)n) < 0) return 0;
        }
    }
}

int main(int argc, char **argv) {
    if (argc != 2 || access("/etc/swactor-systemd-contract", R_OK)) return 1;
    const long port = strtol(argv[1], NULL, 10);
    if (port < 1024 || port > 65535) return 1;
    signal(SIGPIPE, SIG_IGN);

    char bytes[HEAD_MAX];
    size_t head = 0, size = 0;
    while (!head && size < sizeof(bytes)) {
        ssize_t n = read_some(STDIN_FILENO, bytes + size, sizeof(bytes) - size);
        if (n <= 0) return n < 0;
        size += (size_t)n;
        head = head_length(bytes, size);
    }
    if (!head) return 1;

    const struct sockaddr_in addr = { .sin_family = AF_INET, .sin_port = htons((in_port_t)port),
                                     .sin_addr.s_addr = htonl(INADDR_LOOPBACK) };
    int peer = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (peer < 0 || connect(peer, (const struct sockaddr *)&addr, sizeof(addr)) < 0) return 1;
    char node[65];
    int cut = claim_cut(bytes, head, node);
    int rc = send_request(peer, bytes, head, size) < 0 || bridge(peer, bytes, cut, node) < 0;
    close(peer);
    return rc;
}
