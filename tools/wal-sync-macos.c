/* Optional macOS profiler for the group_commit benchmark executable. */
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <stdarg.h>
#include <stdatomic.h>
#include <stdio.h>
#include <string.h>

static _Atomic unsigned long wal_syncs;

static int count_wal_sync(int fd) {
    int result = fcntl(fd, F_FULLFSYNC);
    if (result == 0) {
        int saved_errno = errno;
        char path[PATH_MAX];
        if (fcntl(fd, F_GETPATH, path) == 0) {
            const char *name = strrchr(path, '/');
            if (name && strcmp(name + 1, "wal.log") == 0) {
                atomic_fetch_add_explicit(&wal_syncs, 1, memory_order_relaxed);
            }
        }
        errno = saved_errno;
    }
    return result;
}

static int profile_fcntl(int fd, int command, ...) {
    va_list args;
    switch (command) {
    case F_FULLFSYNC:
        return count_wal_sync(fd);
    case F_GETFD:
    case F_GETFL:
        return fcntl(fd, command);
    case F_SETFD:
    case F_SETFL: {
        va_start(args, command);
        int flags = va_arg(args, int);
        va_end(args);
        return fcntl(fd, command, flags);
    }
    case F_GETPATH: {
        va_start(args, command);
        char *path = va_arg(args, char *);
        va_end(args);
        return fcntl(fd, command, path);
    }
    default:
        fprintf(stderr, "unexpected fcntl command in WAL profiler: %d\n", command);
        errno = EINVAL;
        return -1;
    }
}

__attribute__((destructor))
static void report_wal_syncs(void) {
    fprintf(stderr, "wal_syncs=%lu\n",
            atomic_load_explicit(&wal_syncs, memory_order_relaxed));
}

__attribute__((used, section("__DATA,__interpose")))
static const struct {
    int (*replacement)(int, int, ...);
    int (*original)(int, int, ...);
} interpose_fcntl = {profile_fcntl, fcntl};
