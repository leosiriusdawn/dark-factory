/* Preloaded into strace only. In -D modes strace's forked child becomes the tracer:
   (1) give it /dev/null as stdin/stdout/stderr so it never holds the test's pipes open;
   (2) if DF_TRACER_LOCK names a file, hold an exclusive flock on it for the tracer's whole life,
       so the test side can tell "tracer has exited, trace file is final" by taking the lock. */
#define _GNU_SOURCE
#include <dlfcn.h>
#include <fcntl.h>
#include <stdlib.h>
#include <sys/file.h>
#include <unistd.h>
pid_t fork(void) {
    static pid_t (*real)(void);
    if (!real) real = (pid_t (*)(void))dlsym(RTLD_NEXT, "fork");
    pid_t pid = real();
    if (pid == 0) {
        static int locked;
        const char *lock = getenv("DF_TRACER_LOCK");
        if (lock && !locked) {
            int lfd = open(lock, O_RDWR | O_CREAT | O_CLOEXEC, 0644);
            if (lfd >= 0 && flock(lfd, LOCK_EX) == 0) locked = 1;
        }
        int fd = open("/dev/null", O_RDWR);
        if (fd >= 0) { dup2(fd, 0); dup2(fd, 1); dup2(fd, 2); if (fd > 2) close(fd); }
    }
    return pid;
}
