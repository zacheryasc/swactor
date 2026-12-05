/* Static, trusted guest fixture. This is not the machine init. */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/prctl.h>
#include <sys/statvfs.h>
#include <unistd.h>

int main(int argc, char **argv) {
    char cwd[32];
    struct statvfs root;
    const char *home = getenv("HOME");
    const char *tmp = getenv("TMPDIR");
    if (argc != 2 || strcmp(argv[1], "--probe") != 0 || getpid() != 1 ||
        prctl(PR_GET_NO_NEW_PRIVS, 0, 0, 0, 0) != 1 ||
        !getcwd(cwd, sizeof(cwd)) || strcmp(cwd, "/work") != 0 ||
        !home || strcmp(home, "/work") != 0 ||
        !tmp || strcmp(tmp, "/work/.tmp") != 0 ||
        statvfs("/", &root) != 0 || !(root.f_flag & ST_RDONLY)) {
        fputs("sandbox fixture did not receive the required environment\n", stderr);
        return 1;
    }
    puts("swactor-sandbox-ready-v1");
    return 0;
}
