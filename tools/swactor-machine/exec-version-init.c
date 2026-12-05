/* Disposable fixture: readiness probe matches the environment, but runtime
 * Hello cannot negotiate this helper's version. Never starts a command. */
#include <stdio.h>
#include <string.h>
#include <unistd.h>

int main(int argc, char **argv) {
    if (getpid() != 1) return 1;
    if (argc == 2 && strcmp(argv[1], "--probe") == 0) {
        return puts("swactor-sandbox-ready-v1") == EOF;
    }
    /* v1 Hello is the 5-byte header followed by the 32-byte setup identity. */
    unsigned char frame[37];
    if (fread(frame, 1, sizeof(frame), stdin) != sizeof(frame) ||
        memcmp(frame, (const unsigned char[]){35, 0, 1, 0, 1}, 5) != 0) return 1;
    frame[2] = 2;
    frame[4] = 0x81; /* Ready, with the received identity, in unsupported v2. */
    return fwrite(frame, 1, sizeof(frame), stdout) != sizeof(frame) || fflush(stdout) != 0;
}
