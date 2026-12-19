/* SCRATCH PILOT (<scratch-name>, tracing2, 2026-12-07): minimal LD_PRELOAD file-access recorder.
   Appends one line per call to $DFIP_OUT:  <pid>\t<kind>\t<detail>
   kinds: S start (detail = ppid, program), O open (flags hex, abs path), D opendir (abs path),
          T probe: stat/access/readlink (abs path), E exec (abs-or-bare path; "noenv" when the new
          environment drops LD_PRELOAD), C chdir (abs path), N connect (family, address),
          F fork/vfork/clone child returned (child pid). Relative paths are made absolute with
          getcwd(), *at() paths with /proc/self/fd/<dirfd>. */
#define _GNU_SOURCE
#include <dlfcn.h>
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <spawn.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <sys/un.h>
#include <unistd.h>

static __thread int busy;
static int logfd = -1;
extern char **environ;
extern char *program_invocation_name;

#define REAL(ret, name, ...) \
    static ret (*real_##name)(__VA_ARGS__); \
    if (!real_##name) real_##name = (ret (*)(__VA_ARGS__))dlsym(RTLD_NEXT, #name)

static void emit(char kind, const char *a, const char *b) {
    if (logfd < 0 || busy) return;
    busy = 1;
    int saved = errno;
    char line[PATH_MAX * 2 + 64];
    int n = snprintf(line, sizeof line, "%ld\t%c\t%s%s%s\n", (long)syscall(SYS_getpid), kind,
                     a ? a : "", b ? "\t" : "", b ? b : "");
    if (n > (int)sizeof line) n = sizeof line;
    if (n > 0) (void)!write(logfd, line, n);
    errno = saved;
    busy = 0;
}

static void absolute(int dirfd, const char *path, char *out) {
    if (!path) { strcpy(out, "(null)"); return; }
    if (path[0] == '/') { snprintf(out, PATH_MAX, "%s", path); return; }
    char base[PATH_MAX];
    if (dirfd == AT_FDCWD) {
        if (!getcwd(base, sizeof base)) strcpy(base, "?cwd");
    } else {
        char link[64];
        snprintf(link, sizeof link, "/proc/self/fd/%d", dirfd);
        ssize_t k = syscall(SYS_readlink, link, base, sizeof base - 1);
        if (k < 0) k = 0;
        base[k] = 0;
    }
    snprintf(out, PATH_MAX, "%s/%s", base, path);
}

static void path_event(char kind, int dirfd, const char *path, const char *extra) {
    if (logfd < 0 || busy) return;
    busy = 1;
    char abs_path[PATH_MAX];
    absolute(dirfd, path, abs_path);
    busy = 0;
    emit(kind, abs_path, extra);
}

static void open_event(int dirfd, const char *path, int flags) {
    char f[16];
    snprintf(f, sizeof f, "%x", flags);
    path_event((flags & O_DIRECTORY) ? 'D' : 'O', dirfd, path, f);
}

__attribute__((constructor)) static void start(void) {
    const char *out = getenv("DFIP_OUT");
    if (!out) return;
    logfd = (int)syscall(SYS_openat, AT_FDCWD, out, O_WRONLY | O_APPEND | O_CREAT | O_CLOEXEC, 0644);
    char ppid[32];
    snprintf(ppid, sizeof ppid, "%ld", (long)getppid());
    char exe[PATH_MAX];
    ssize_t k = syscall(SYS_readlink, "/proc/self/exe", exe, sizeof exe - 1);
    if (k < 0) k = 0;
    exe[k] = 0;
    emit('S', ppid, exe);
}

/* ---- opens ---- */
#define OPEN_MODE(flags) mode_t mode = 0; \
    if ((flags) & (O_CREAT | __O_TMPFILE)) { va_list ap; va_start(ap, flags); mode = va_arg(ap, mode_t); va_end(ap); }

int open(const char *path, int flags, ...) { OPEN_MODE(flags); REAL(int, open, const char *, int, ...); open_event(AT_FDCWD, path, flags); return real_open(path, flags, mode); }
int open64(const char *path, int flags, ...) { OPEN_MODE(flags); REAL(int, open64, const char *, int, ...); open_event(AT_FDCWD, path, flags); return real_open64(path, flags, mode); }
int openat(int d, const char *path, int flags, ...) { OPEN_MODE(flags); REAL(int, openat, int, const char *, int, ...); open_event(d, path, flags); return real_openat(d, path, flags, mode); }
int openat64(int d, const char *path, int flags, ...) { OPEN_MODE(flags); REAL(int, openat64, int, const char *, int, ...); open_event(d, path, flags); return real_openat64(d, path, flags, mode); }
int __open_2(const char *path, int flags) { REAL(int, __open_2, const char *, int); open_event(AT_FDCWD, path, flags); return real___open_2(path, flags); }
int __open64_2(const char *path, int flags) { REAL(int, __open64_2, const char *, int); open_event(AT_FDCWD, path, flags); return real___open64_2(path, flags); }
int __openat_2(int d, const char *path, int flags) { REAL(int, __openat_2, int, const char *, int); open_event(d, path, flags); return real___openat_2(d, path, flags); }
int __openat64_2(int d, const char *path, int flags) { REAL(int, __openat64_2, int, const char *, int); open_event(d, path, flags); return real___openat64_2(d, path, flags); }
FILE *fopen(const char *path, const char *m) { REAL(FILE *, fopen, const char *, const char *); path_event('O', AT_FDCWD, path, m); return real_fopen(path, m); }
FILE *fopen64(const char *path, const char *m) { REAL(FILE *, fopen64, const char *, const char *); path_event('O', AT_FDCWD, path, m); return real_fopen64(path, m); }
FILE *freopen(const char *path, const char *m, FILE *s) { REAL(FILE *, freopen, const char *, const char *, FILE *); if (path) path_event('O', AT_FDCWD, path, m); return real_freopen(path, m, s); }
FILE *freopen64(const char *path, const char *m, FILE *s) { REAL(FILE *, freopen64, const char *, const char *, FILE *); if (path) path_event('O', AT_FDCWD, path, m); return real_freopen64(path, m, s); }

/* ---- listings ---- */
DIR *opendir(const char *path) { REAL(DIR *, opendir, const char *); path_event('D', AT_FDCWD, path, "opendir"); return real_opendir(path); }
int scandir(const char *path, struct dirent ***nl, int (*f)(const struct dirent *), int (*c)(const struct dirent **, const struct dirent **)) {
    REAL(int, scandir, const char *, struct dirent ***, int (*)(const struct dirent *), int (*)(const struct dirent **, const struct dirent **));
    path_event('D', AT_FDCWD, path, "scandir"); return real_scandir(path, nl, f, c);
}

/* ---- probes ---- */
int stat(const char *p, struct stat *b) { REAL(int, stat, const char *, struct stat *); path_event('T', AT_FDCWD, p, "stat"); return real_stat(p, b); }
int stat64(const char *p, struct stat64 *b) { REAL(int, stat64, const char *, struct stat64 *); path_event('T', AT_FDCWD, p, "stat"); return real_stat64(p, b); }
int lstat(const char *p, struct stat *b) { REAL(int, lstat, const char *, struct stat *); path_event('T', AT_FDCWD, p, "lstat"); return real_lstat(p, b); }
int lstat64(const char *p, struct stat64 *b) { REAL(int, lstat64, const char *, struct stat64 *); path_event('T', AT_FDCWD, p, "lstat"); return real_lstat64(p, b); }
int fstatat(int d, const char *p, struct stat *b, int f) { REAL(int, fstatat, int, const char *, struct stat *, int); if (p && *p) path_event('T', d, p, "fstatat"); return real_fstatat(d, p, b, f); }
int fstatat64(int d, const char *p, struct stat64 *b, int f) { REAL(int, fstatat64, int, const char *, struct stat64 *, int); if (p && *p) path_event('T', d, p, "fstatat"); return real_fstatat64(d, p, b, f); }
int statx(int d, const char *p, int f, unsigned m, struct statx *b) { REAL(int, statx, int, const char *, int, unsigned, struct statx *); if (p && *p) path_event('T', d, p, "statx"); return real_statx(d, p, f, m, b); }
int access(const char *p, int m) { REAL(int, access, const char *, int); path_event('T', AT_FDCWD, p, "access"); return real_access(p, m); }
int faccessat(int d, const char *p, int m, int f) { REAL(int, faccessat, int, const char *, int, int); path_event('T', d, p, "faccessat"); return real_faccessat(d, p, m, f); }
int euidaccess(const char *p, int m) { REAL(int, euidaccess, const char *, int); path_event('T', AT_FDCWD, p, "euidaccess"); return real_euidaccess(p, m); }
int eaccess(const char *p, int m) { REAL(int, eaccess, const char *, int); path_event('T', AT_FDCWD, p, "eaccess"); return real_eaccess(p, m); }
ssize_t readlink(const char *p, char *b, size_t n) { REAL(ssize_t, readlink, const char *, char *, size_t); path_event('T', AT_FDCWD, p, "readlink"); return real_readlink(p, b, n); }
ssize_t readlinkat(int d, const char *p, char *b, size_t n) { REAL(ssize_t, readlinkat, int, const char *, char *, size_t); path_event('T', d, p, "readlinkat"); return real_readlinkat(d, p, b, n); }
char *realpath(const char *p, char *r) { REAL(char *, realpath, const char *, char *); path_event('T', AT_FDCWD, p, "realpath"); return real_realpath(p, r); }

/* ---- cwd ---- */
int chdir(const char *p) { REAL(int, chdir, const char *); path_event('C', AT_FDCWD, p, NULL); return real_chdir(p); }
int fchdir(int fd) {
    REAL(int, fchdir, int);
    char link[64], target[PATH_MAX];
    snprintf(link, sizeof link, "/proc/self/fd/%d", fd);
    ssize_t k = syscall(SYS_readlink, link, target, sizeof target - 1);
    if (k < 0) k = 0;
    target[k] = 0;
    emit('C', target, "fchdir");
    return real_fchdir(fd);
}

/* ---- exec ---- */
static const char *env_flag(char *const envp[]) {
    if (!envp) return "noenv";
    for (char *const *e = envp; *e; e++) if (strncmp(*e, "LD_PRELOAD=", 11) == 0 && strstr(*e, "dfip")) return "env";
    return "noenv";
}
int execve(const char *p, char *const a[], char *const e[]) { REAL(int, execve, const char *, char *const *, char *const *); path_event('E', AT_FDCWD, p, env_flag(e)); return real_execve(p, a, e); }
int execv(const char *p, char *const a[]) { REAL(int, execv, const char *, char *const *); path_event('E', AT_FDCWD, p, env_flag(environ)); return real_execv(p, a); }
int execvp(const char *p, char *const a[]) { REAL(int, execvp, const char *, char *const *); emit('E', p, env_flag(environ)); return real_execvp(p, a); }
int execvpe(const char *p, char *const a[], char *const e[]) { REAL(int, execvpe, const char *, char *const *, char *const *); emit('E', p, env_flag(e)); return real_execvpe(p, a, e); }
int fexecve(int fd, char *const a[], char *const e[]) { REAL(int, fexecve, int, char *const *, char *const *); emit('E', "(fexecve)", env_flag(e)); return real_fexecve(fd, a, e); }
int posix_spawn(pid_t *pid, const char *p, const posix_spawn_file_actions_t *fa, const posix_spawnattr_t *at, char *const a[], char *const e[]) {
    REAL(int, posix_spawn, pid_t *, const char *, const posix_spawn_file_actions_t *, const posix_spawnattr_t *, char *const *, char *const *);
    path_event('E', AT_FDCWD, p, env_flag(e)); return real_posix_spawn(pid, p, fa, at, a, e);
}
int posix_spawnp(pid_t *pid, const char *p, const posix_spawn_file_actions_t *fa, const posix_spawnattr_t *at, char *const a[], char *const e[]) {
    REAL(int, posix_spawnp, pid_t *, const char *, const posix_spawn_file_actions_t *, const posix_spawnattr_t *, char *const *, char *const *);
    emit('E', p, env_flag(e)); return real_posix_spawnp(pid, p, fa, at, a, e);
}

/* ---- fork ---- */
pid_t fork(void) {
    REAL(pid_t, fork, void);
    pid_t r = real_fork();
    if (r > 0) { char c[32]; snprintf(c, sizeof c, "%d", r); emit('F', c, NULL); }
    else if (r == 0) { char c[32]; snprintf(c, sizeof c, "%ld", (long)getppid()); emit('S', c, "(fork)"); }
    return r;
}

/* ---- network ---- */
int connect(int fd, const struct sockaddr *addr, socklen_t len) {
    REAL(int, connect, int, const struct sockaddr *, socklen_t);
    char a[PATH_MAX + 16] = "?";
    if (addr && addr->sa_family == AF_INET) {
        const struct sockaddr_in *in = (const void *)addr; char ip[INET_ADDRSTRLEN];
        inet_ntop(AF_INET, &in->sin_addr, ip, sizeof ip); snprintf(a, sizeof a, "inet:%s:%d", ip, ntohs(in->sin_port));
    } else if (addr && addr->sa_family == AF_INET6) {
        const struct sockaddr_in6 *in = (const void *)addr; char ip[INET6_ADDRSTRLEN];
        inet_ntop(AF_INET6, &in->sin6_addr, ip, sizeof ip); snprintf(a, sizeof a, "inet6:%s:%d", ip, ntohs(in->sin6_port));
    } else if (addr && addr->sa_family == AF_UNIX) {
        const struct sockaddr_un *un = (const void *)addr;
        if (un->sun_path[0]) snprintf(a, sizeof a, "unix:%s", un->sun_path); else snprintf(a, sizeof a, "unix:@%s", un->sun_path + 1);
    } else if (addr) snprintf(a, sizeof a, "family:%d", addr->sa_family);
    emit('N', a, NULL);
    return real_connect(fd, addr, len);
}

/* ---- v2 additions: the pre-2.33 glibc stat ABI (python-build-standalone links these), fortified
   realpath, fd-based listings, statvfs ---- */
int __xstat(int v, const char *p, struct stat *b) { REAL(int, __xstat, int, const char *, struct stat *); path_event('T', AT_FDCWD, p, "__xstat"); return real___xstat(v, p, b); }
int __xstat64(int v, const char *p, struct stat64 *b) { REAL(int, __xstat64, int, const char *, struct stat64 *); path_event('T', AT_FDCWD, p, "__xstat64"); return real___xstat64(v, p, b); }
int __lxstat(int v, const char *p, struct stat *b) { REAL(int, __lxstat, int, const char *, struct stat *); path_event('T', AT_FDCWD, p, "__lxstat"); return real___lxstat(v, p, b); }
int __lxstat64(int v, const char *p, struct stat64 *b) { REAL(int, __lxstat64, int, const char *, struct stat64 *); path_event('T', AT_FDCWD, p, "__lxstat64"); return real___lxstat64(v, p, b); }
int __fxstatat(int v, int d, const char *p, struct stat *b, int f) { REAL(int, __fxstatat, int, int, const char *, struct stat *, int); if (*p) path_event('T', d, p, "__fxstatat"); return real___fxstatat(v, d, p, b, f); }
int __fxstatat64(int v, int d, const char *p, struct stat64 *b, int f) { REAL(int, __fxstatat64, int, int, const char *, struct stat64 *, int); if (*p) path_event('T', d, p, "__fxstatat64"); return real___fxstatat64(v, d, p, b, f); }
char *__realpath_chk(const char *p, char *r, size_t n) { REAL(char *, __realpath_chk, const char *, char *, size_t); path_event('T', AT_FDCWD, p, "realpath"); return real___realpath_chk(p, r, n); }
DIR *fdopendir(int fd) {
    REAL(DIR *, fdopendir, int);
    char link[64], target[PATH_MAX];
    snprintf(link, sizeof link, "/proc/self/fd/%d", fd);
    ssize_t k = syscall(SYS_readlink, link, target, sizeof target - 1);
    if (k < 0) k = 0;
    target[k] = 0;
    emit('D', target, "fdopendir");
    return real_fdopendir(fd);
}
