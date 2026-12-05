/* Optional trusted launcher. Both paths are fixed at build time by the
 * administrator. The target and its parent directories must be immutable to
 * the member; the log must be pre-created and must not be rotated or truncated.
 */
#include <fcntl.h>
#include <stdio.h>
#include <sys/stat.h>
#include <unistd.h>

int main(int argc, char **argv) {
    if (argc < 1 || geteuid() == 0 || geteuid() != getuid()) {
        fputs("launch recorder: requires the unprivileged member identity\n", stderr);
        return 1;
    }

    int log = open(LAUNCH_LOG, O_WRONLY | O_APPEND | O_DSYNC | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK);
    if (log < 0) {
        perror("launch recorder: open start log");
        return 1;
    }
    struct stat st;
    if (fstat(log, &st) < 0 || !S_ISREG(st.st_mode) || st.st_uid != geteuid() ||
        st.st_nlink != 1 || (st.st_mode & 07777) != 0600) {
        fputs("launch recorder: expected a private member-owned start log\n", stderr);
        return 1;
    }
    static const char record[] = "launch\n";
    if (write(log, record, sizeof(record) - 1) != sizeof(record) - 1 || close(log) < 0) {
        fputs("launch recorder: could not commit a complete start record\n", stderr);
        return 1;
    }

    /* No child process: keep the supervisor's PID, parent, and handoff intact. */
    argv[0] = LAUNCH_TARGET;
    execv(argv[0], argv);
    perror("launch recorder: exec trusted launcher");
    return 1;
}
