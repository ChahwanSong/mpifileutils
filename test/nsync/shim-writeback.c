#define _GNU_SOURCE
#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>

/* fault injection: write-back errors reported at fsync()/close(), as NFS does for data that write()
 * accepted. Only for a regular file open for writing whose /proc/self/fd target starts with
 * $SHIM_WB_PREFIX:
 *   SHIM_WB_FSYNC=ENOSPC|EDQUOT|EIO|EINVAL  fsync() fails with that errno, once per descriptor
 *                                           (Linux reports a write-back error once; a retry passes)
 *   SHIM_WB_CLOSE=ENOSPC|EDQUOT|EIO         close() really closes the descriptor, then reports -1
 *   SHIM_WB_RANK=N                          only in MPI rank N (OMPI_COMM_WORLD_RANK); default all
 *   SHIM_WB_SWAP=<victim>                   after an injected close failure, replace the file with a
 *                                           symlink to <victim> (someone who can write the destination
 *                                           racing the truncation of the failed file)
 *   SHIM_WB_TRACE=1                         print "shim-wb: fsync-call `<path>'" for every fsync() of a
 *                                           matching descriptor, injected or not
 * Each injected failure prints "shim-wb: <fsync|close> `<path>' -> errno N" to stderr. */

#define SHIM_MAXFD 65536
static unsigned char fsync_failed[SHIM_MAXFD];

static int shim_errno(const char* var)
{
    const char* v = getenv(var);
    if (v == NULL || *v == '\0') {
        return 0;
    }
    if (strcmp(v, "ENOSPC") == 0) {
        return ENOSPC;
    }
    if (strcmp(v, "EDQUOT") == 0) {
        return EDQUOT;
    }
    if (strcmp(v, "EIO") == 0) {
        return EIO;
    }
    if (strcmp(v, "EINVAL") == 0) {
        return EINVAL;
    }
    return atoi(v);
}

static int shim_match(int fd, char* target, size_t size)
{
    const char* prefix = getenv("SHIM_WB_PREFIX");
    if (prefix == NULL || *prefix == '\0' || fd < 0) {
        return 0;
    }
    const char* rank = getenv("SHIM_WB_RANK");
    if (rank != NULL && *rank != '\0') {
        const char* me = getenv("OMPI_COMM_WORLD_RANK");
        if (me == NULL || strcmp(me, rank) != 0) {
            return 0;
        }
    }
    int saved = errno;
    int match = 0;
    int fl = fcntl(fd, F_GETFL);
    struct stat st;
    if (fl != -1 && (fl & O_ACCMODE) != O_RDONLY && fstat(fd, &st) == 0 && S_ISREG(st.st_mode)) {
        char link[64];
        snprintf(link, sizeof(link), "/proc/self/fd/%d", fd);
        ssize_t n = readlink(link, target, size - 1);
        if (n > 0) {
            target[n] = '\0';
            match = (strncmp(target, prefix, strlen(prefix)) == 0);
        }
    }
    errno = saved;
    return match;
}

int fsync(int fd)
{
    static int (*real)(int) = NULL;
    if (real == NULL) {
        real = (int (*)(int))dlsym(RTLD_NEXT, "fsync");
    }
    int err = shim_errno("SHIM_WB_FSYNC");
    char target[4096];
    const char* trace = getenv("SHIM_WB_TRACE");
    if (trace != NULL && *trace != '\0' && shim_match(fd, target, sizeof(target))) {
        fprintf(stderr, "shim-wb: fsync-call `%s'\n", target);
    }
    if (err != 0 && fd >= 0 && fd < SHIM_MAXFD && ! fsync_failed[fd] && shim_match(fd, target, sizeof(target))) {
        fsync_failed[fd] = 1;
        fprintf(stderr, "shim-wb: fsync `%s' -> errno %d\n", target, err);
        errno = err;
        return -1;
    }
    return real(fd);
}

int close(int fd)
{
    static int (*real)(int) = NULL;
    if (real == NULL) {
        real = (int (*)(int))dlsym(RTLD_NEXT, "close");
    }
    int err = shim_errno("SHIM_WB_CLOSE");
    char target[4096];
    int inject = (err != 0 && shim_match(fd, target, sizeof(target)));
    if (fd >= 0 && fd < SHIM_MAXFD) {
        fsync_failed[fd] = 0;
    }
    int rc = real(fd);
    if (inject && rc == 0) {
        fprintf(stderr, "shim-wb: close `%s' -> errno %d\n", target, err);
        const char* victim = getenv("SHIM_WB_SWAP");
        if (victim != NULL && *victim != '\0') {
            if (unlink(target) == 0 && symlink(victim, target) == 0) {
                fprintf(stderr, "shim-wb: swapped `%s' -> symlink to `%s'\n", target, victim);
            }
        }
        errno = err;
        return -1;
    }
    return rc;
}
