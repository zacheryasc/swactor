#define _POSIX_C_SOURCE 200809L
#include <errno.h>
#include <fcntl.h>
#include <linux/fiemap.h>
#include <linux/fs.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/ioctl.h>
#include <sys/stat.h>
#include <unistd.h>

enum { MIB = 1024 * 1024, IMAGE_BYTES = 64 * MIB, SENTINEL_BYTES = 64 * 1024 };

static _Noreturn void fail(const char *operation) {
    perror(operation);
    exit(1);
}

static _Noreturn void reject(const char *message) {
    fprintf(stderr, "%s\n", message);
    exit(1);
}

static void close_file(int fd) {
    if (close(fd) < 0)
        fail("close");
}

static int write_all(int fd, const unsigned char *bytes, size_t count) {
    while (count) {
        ssize_t written = write(fd, bytes, count);
        if (written < 0 && errno == EINTR)
            continue;
        if (written < 0)
            return -1;
        if (written == 0) {
            errno = EIO;
            return -1;
        }
        bytes += written;
        count -= (size_t)written;
    }
    return 0;
}

static int sync_file(int fd) {
    int result;
    do {
        result = fsync(fd);
    } while (result < 0 && errno == EINTR);
    return result;
}

static void sync_workspace(void) {
    int fd = open("/work", O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (fd < 0 || sync_file(fd) < 0)
        fail("open and sync /work");
    close_file(fd);
}

static void fill(void) {
    int fd = open("/work/payload", O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0600);
    if (fd < 0)
        fail("open /work/payload");
    static unsigned char chunk[MIB];
    memset(chunk, 0xa7, sizeof(chunk));
    // Sync every chunk so dirty data cannot mask a failed disk allocation.
    // Count only bytes whose fsync returned success.
    for (size_t synced = 0; synced < IMAGE_BYTES; synced += sizeof(chunk)) {
        const char *operation;
        if (write_all(fd, chunk, sizeof(chunk)) < 0)
            operation = "write";
        else if (sync_file(fd) < 0)
            operation = "fsync";
        else
            continue;
        if (errno != ENOSPC)
            fail(operation);
        close_file(fd);
        printf("ENOSPC %s %zu\n", operation, synced);
        return;
    }
    reject("the guest accepted an image's worth of synced payload without ENOSPC");
}

static void sentinel(void) {
    int fd = open("/work/sentinel", O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0600);
    if (fd < 0)
        fail("open /work/sentinel");
    static unsigned char bytes[SENTINEL_BYTES];
    memset(bytes, 0x5d, sizeof(bytes));
    if (write_all(fd, bytes, sizeof(bytes)) < 0 || sync_file(fd) < 0)
        fail("write and sync /work/sentinel");
    close_file(fd);
    sync_workspace();
    printf("sentinel %d\n", SENTINEL_BYTES);
}

static void delete_payload(void) {
    if (unlink("/work/payload") < 0)
        fail("unlink /work/payload");
    sync_workspace();
    puts("deleted payload");
}

// Controller-only observation of the native ext4 backing, independent of the
// member, workspace owner, and their journals.
static void image(const char *path) {
    int fd = open(path, O_RDONLY | O_NOFOLLOW | O_CLOEXEC);
    if (fd < 0)
        fail(path);
    struct stat stat;
    if (fstat(fd, &stat) < 0)
        fail("fstat image");
    if (!S_ISREG(stat.st_mode) || stat.st_size != IMAGE_BYTES)
        reject("workspace backing is not a regular, fixed-size image");

    enum { EXTENTS = 32 };
    struct fiemap *map = calloc(1, sizeof(*map) + EXTENTS * sizeof(map->fm_extents[0]));
    if (!map)
        fail("allocate FIEMAP buffer");
    uint64_t end = 0;
    while (end < IMAGE_BYTES) {
        map->fm_start = end;
        map->fm_length = IMAGE_BYTES - end;
        map->fm_flags = FIEMAP_FLAG_SYNC;
        map->fm_extent_count = EXTENTS;
        map->fm_mapped_extents = 0;
        if (ioctl(fd, FS_IOC_FIEMAP, map) < 0)
            fail("FIEMAP");
        if (map->fm_mapped_extents == 0 || map->fm_mapped_extents > EXTENTS)
            reject("FIEMAP did not cover the image");
        for (uint32_t i = 0; i < map->fm_mapped_extents; i++) {
            const struct fiemap_extent *extent = &map->fm_extents[i];
            if (extent->fe_logical != end || !extent->fe_physical || !extent->fe_length ||
                extent->fe_length > IMAGE_BYTES - end ||
                (extent->fe_flags & ~(FIEMAP_EXTENT_LAST | FIEMAP_EXTENT_UNWRITTEN)))
                reject("FIEMAP found a hole or a non-funded extent");
            end += extent->fe_length;
        }
    }
    free(map);
    close_file(fd);
    printf("funded %d\n", IMAGE_BYTES);
}

int main(int argc, char **argv) {
    if (argc == 2 && strcmp(argv[1], "fill") == 0)
        fill();
    else if (argc == 2 && strcmp(argv[1], "delete") == 0)
        delete_payload();
    else if (argc == 2 && strcmp(argv[1], "sentinel") == 0)
        sentinel();
    else if (argc == 3 && strcmp(argv[1], "image") == 0)
        image(argv[2]);
    else
        reject("usage: workspace-fill fill | delete | sentinel | image PATH");
    return 0;
}
