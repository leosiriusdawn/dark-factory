/* The child tracer's shim, preloaded into strace only, never into a traced program. Its one home
   is df_child_trace.py::build_shim, which compiles it; df_child_trace.py::strace_command preloads it.

   Under -DD strace forks its tracer as a detached grandchild of the process that runs the traced
   program. In each process strace forks, this fork takes an exclusive flock on the file
   DF_CHILD_TRACE_LOCK names, once, held for the process's life and inherited by the grandchild
   tracer, so the other side can tell a trace is final by taking the lock; and it puts /dev/null
   on descriptors 0-2, so the tracer never holds the test's pipes open.

   Its second duty: when DF_CHILD_TRACE_CPU names a file, each process this fork made appends one
   line "<pid> <user seconds> <system seconds>\n" of its own getrusage to that file as it exits, in
   a single write. Nobody reaps the detached tracer, so this is the only exact figure of its CPU;
   df_child_trace.py::read_tracer_cpu reads the file.

   No strace-only form does this: strace has no option to drop its tracer's descriptors, and any
   descriptor handed through strace to the traced program is inherited by the forked tracer too,
   so only code that runs in the tracer after its fork can drop it. */
#define _GNU_SOURCE
#include <dlfcn.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/file.h>
#include <sys/resource.h>
#include <unistd.h>

static int forked;

pid_t fork(void) {
    static pid_t (*real_fork)(void);
    static int locked;
    if (!real_fork) real_fork = (pid_t (*)(void))dlsym(RTLD_NEXT, "fork");
    pid_t pid = real_fork();
    if (pid != 0) return pid;
    forked = 1;
    const char *lock = getenv("DF_CHILD_TRACE_LOCK");
    if (lock && !locked) {
        int lock_fd = open(lock, O_RDWR | O_CREAT | O_CLOEXEC, 0644);
        if (lock_fd >= 0 && flock(lock_fd, LOCK_EX) == 0) locked = 1;
    }
    int null_fd = open("/dev/null", O_RDWR);
    if (null_fd >= 0) {
        dup2(null_fd, 0);
        dup2(null_fd, 1);
        dup2(null_fd, 2);
        if (null_fd > 2) close(null_fd);
    }
    return pid;
}

__attribute__((destructor)) static void report_cpu(void) {
    const char *report = getenv("DF_CHILD_TRACE_CPU");
    struct rusage usage;
    if (!forked || !report || getrusage(RUSAGE_SELF, &usage) != 0) return;
    char line[96];
    int length = snprintf(line, sizeof line, "%ld %ld.%06ld %ld.%06ld\n", (long)getpid(),
                          (long)usage.ru_utime.tv_sec, (long)usage.ru_utime.tv_usec,
                          (long)usage.ru_stime.tv_sec, (long)usage.ru_stime.tv_usec);
    if (length <= 0 || length >= (int)sizeof line) return;
    int report_fd = open(report, O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC, 0644);
    if (report_fd < 0) return;
    ssize_t written = write(report_fd, line, (size_t)length); /* a short one is refused as partial */
    (void)written;
    close(report_fd);
}
