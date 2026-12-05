/* VM fixture only: independently count calls to the real trusted launcher. */
#include <fcntl.h>
#include <poll.h>
#include <stdio.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

int main(int argc, char **argv) {
    const char expected[] = WITNESS_MODE "\n";
    char mode[sizeof(expected)];
    int fixture = open("/etc/swactor-systemd-contract", O_RDONLY | O_NOFOLLOW | O_CLOEXEC);
    if (fixture < 0) return 1;
    ssize_t size = read(fixture, mode, sizeof(mode));
    close(fixture);
    if (argc < 2 || geteuid() != 1000 || size != (ssize_t)sizeof(expected) - 1 ||
        memcmp(mode, expected, sizeof(expected) - 1)) return 1;

    int count = open("/state/fixture/" WITNESS_MODE "-launch-count", O_WRONLY | O_APPEND | O_CREAT |
        O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK | O_DSYNC, 0600);
    struct stat st;
    if (count < 0 || fstat(count, &st) < 0 || !S_ISREG(st.st_mode) || st.st_uid != geteuid() ||
        write(count, "launch\n", 7) != 7 || close(count) < 0) {
        fputs("launcher witness could not record the invocation\n", stderr);
        return 1;
    }
#ifdef WITNESS_FAIL_ARM
    if (unlink("/state/fixture/" WITNESS_FAIL_ARM) == 0) return 1;
#endif
#ifdef WITNESS_FAIL_DELAY_MS
    if (access("/state/fixture/m09g-fail-armed", F_OK) == 0) {
        dprintf(2, "launcher witness m09g failing after delay\n");
        poll(NULL, 0, WITNESS_FAIL_DELAY_MS);
        return 1;
    }
#endif
    int arm = open("/state/fixture/m08b-launch-arm", O_RDONLY | O_NOFOLLOW | O_CLOEXEC);
    if (arm >= 0) {
        struct stat gate;
        if (fstat(arm, &gate) == 0 && S_ISREG(gate.st_mode)) {
            int marker = open("/state/fixture/.m08b-launch-cut.tmp",
                O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC | O_NOFOLLOW, 0600);
            if (marker < 0 || write(marker, "gated\n", 6) != 6 || close(marker) < 0)
                return 1;
            if (rename("/state/fixture/.m08b-launch-cut.tmp", "/state/fixture/m08b-launch-cut") != 0)
                return 1;
            int release = open("/state/fixture/m08b-launch-release", O_RDONLY | O_CLOEXEC | O_NOFOLLOW);
            char byte;
            if (release < 0 || read(release, &byte, 1) != 1)
                return 1;
            close(release);
        }
        close(arm);
    }

    argv[0] = "/bin/swactor-machine-launch";
    execv(argv[0], argv);
    perror("execv machine launcher");
    return 1;
}
