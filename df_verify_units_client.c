/* The test-unit cache's compiled client, $DF_VERIFY_UNITS (plans/verify-result-cache-prd-a8-recorded-runs.md
   A8.4, leaf B). df_verify_units.py::build compiles it with df_verify_units.py::client_defines:
   DF_VU_PYTHON (the interpreter), DF_VU_ENTRY (df_verify_units.py), DF_VU_SHIM (the tracer's shim),
   and every name, token and constant it shares with Python as a DF_VU_ define, taken from that
   name's one home there. A renamed name is a new define, so a new client is built.

   It runs `run` itself, so no interpreter starts for each Rust test, and execs every other call to
   `DF_VU_PYTHON -E DF_VU_ENTRY <call>...`. It is mechanical: it decides nothing about recording or
   replaying and defines no format of its own. Before the first attempt of a unit of a class open
   does not decide, it calls `decide` once. It then reads the unit's held descriptor, compares the
   command it renders with the held command byte for byte, and replays a held REPLAY whose command
   matched. A unit that then failed although its recording held is run again, up to DF_VU_LATER_RUNS
   times: Python's `later-run` call decides before each whether it is made and for how long, and this
   client performs it as it did the first attempt. A unit of a class the conf calls unobserved is decided
   like any other and then started without the tracer, its later runs alone being observed. Every file it reads or writes is defined in Python:
   - the client conf it reads, and fnv_key, the conf's and a decision directory's name:
     orchestrator/src/orchestrator/verify_cache/units/client_setup.py (framing: tagged_fields.py);
   - the decision directory, its held descriptor, the held command and the recorded outputs:
     orchestrator/src/orchestrator/verify_cache/units/decide.py;
   - the journal records it appends (Preparing, Entered, Ended, Replayed, LaterRunEnded, Fault) and every name
     inside a session directory: orchestrator/src/orchestrator/verify_cache/units/journal.py;
   - the limit a granted later run may take: orchestrator/src/orchestrator/verify_cache/units/later_runs.py;
   - the unit's command file, its placeholders, the output copies and the untraced mark:
     orchestrator/src/orchestrator/verify_cache/units/collector.py;
   - strace's command line and its whole-token sentinels: df_child_trace.py::strace_template.
   The conf's, the held descriptor's and the command file's tags and the journal's JSON keys are
   still spelled here. A
   disagreement there is loud: a conf it cannot read makes it run the test untraced and journal a
   Fault, a command file Python cannot read is that unit's FAULT, and close names every journal
   line that is no record. tests/scripts/test_df_verify_units_run.py and test_df_verify_units_later_runs.py
   pin that the two sides agree. */
#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <math.h>
#include <poll.h>
#include <sched.h>
#include <signal.h>
#include <stdarg.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/prctl.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#if !defined(DF_VU_PYTHON) || !defined(DF_VU_ENTRY) || !defined(DF_VU_SHIM)
#error "build through df_verify_units.py --build, which defines DF_VU_PYTHON, DF_VU_ENTRY, DF_VU_SHIM and every DF_VU_ name"
#endif

extern char **environ;

#define UNIT_DIR_TEMPLATE "u-XXXXXX"
#define DEFAULT_TEMP "/tmp"

/* --- growable bytes ------------------------------------------------------------------------- */

typedef struct {
    char *data;
    size_t length, capacity;
} Buffer;

static void add(Buffer *buffer, const void *bytes, size_t length) {
    if (buffer->length + length + 1 > buffer->capacity) {
        size_t capacity = buffer->capacity ? buffer->capacity : 256;
        while (capacity < buffer->length + length + 1) capacity *= 2;
        char *grown = realloc(buffer->data, capacity);
        if (!grown) abort();
        buffer->data = grown;
        buffer->capacity = capacity;
    }
    memcpy(buffer->data + buffer->length, bytes, length);
    buffer->length += length;
    buffer->data[buffer->length] = '\0';
}

static void add_text(Buffer *buffer, const char *text) { add(buffer, text, strlen(text)); }

static void add_format(Buffer *buffer, const char *format, ...) {
    char *text;
    va_list arguments;
    va_start(arguments, format);
    int length = vasprintf(&text, format, arguments);
    va_end(arguments);
    if (length < 0) abort();
    add(buffer, text, (size_t)length);
    free(text);
}

static char *format(const char *format, ...) {
    char *text;
    va_list arguments;
    va_start(arguments, format);
    int length = vasprintf(&text, format, arguments);
    va_end(arguments);
    if (length < 0) abort();
    return text;
}

static int read_file(const char *path, Buffer *into) {
    int descriptor = open(path, O_RDONLY | O_CLOEXEC);
    if (descriptor < 0) return -1;
    char chunk[65536];
    ssize_t count;
    while ((count = read(descriptor, chunk, sizeof chunk)) != 0) {
        if (count < 0 && errno == EINTR) continue;
        if (count < 0) {
            close(descriptor);
            return -1;
        }
        add(into, chunk, (size_t)count);
    }
    close(descriptor);
    if (!into->data) add(into, "", 0);
    return 0;
}

static int write_all(int descriptor, const char *data, size_t length) {
    while (length > 0) {
        ssize_t count = write(descriptor, data, length);
        if (count < 0 && errno == EINTR) continue;
        if (count <= 0) return -1;
        data += count;
        length -= (size_t)count;
    }
    return 0;
}

static int write_file(const char *path, const char *data, size_t length) {
    int descriptor = open(path, O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    if (descriptor < 0) return -1;
    int written = write_all(descriptor, data, length);
    return close(descriptor) == 0 ? written : -1;
}

static int copy_file(const char *source, const char *target) {
    Buffer content = {0};
    if (read_file(source, &content) != 0) return -1;
    int copied = write_file(target, content.data, content.length);
    free(content.data);
    return copied;
}

/* --- the journal (units/journal.py) --------------------------------------------------------- */

/* The length of the valid UTF-8 sequence of two or more bytes at *text*, or 0. */
static int utf8_length(const unsigned char *text) {
    unsigned char first = text[0];
    if (first >= 0xC2 && first <= 0xDF) return (text[1] & 0xC0) == 0x80 ? 2 : 0;
    if (first >= 0xE0 && first <= 0xEF) {
        unsigned char low = first == 0xE0 ? 0xA0 : 0x80, high = first == 0xED ? 0x9F : 0xBF;
        return text[1] >= low && text[1] <= high && (text[2] & 0xC0) == 0x80 ? 3 : 0;
    }
    if (first >= 0xF0 && first <= 0xF4) {
        unsigned char low = first == 0xF0 ? 0x90 : 0x80, high = first == 0xF4 ? 0x8F : 0xBF;
        return text[1] >= low && text[1] <= high && (text[2] & 0xC0) == 0x80 && (text[3] & 0xC0) == 0x80 ? 4 : 0;
    }
    return 0;
}

/* *text* as a JSON string. A byte that is not part of valid UTF-8 is written as the lone surrogate
   U+DC80 + (byte - 0x80), which Python's os.fsencode turns back into that byte. */
static void add_json_string(Buffer *buffer, const char *text) {
    add_text(buffer, "\"");
    for (const unsigned char *at = (const unsigned char *)text; *at;) {
        int sequence = *at >= 0x80 ? utf8_length(at) : 1;
        if (*at == '"' || *at == '\\') {
            add_format(buffer, "\\%c", *at);
        } else if (*at < 0x20) {
            add_format(buffer, "\\u%04x", *at);
        } else if (sequence == 0) {
            add_format(buffer, "\\u%04x", 0xDC00 + *at);
            sequence = 1;
        } else {
            add(buffer, at, (size_t)sequence);
        }
        at += sequence;
    }
    add_text(buffer, "\"");
}

static void add_json_text_or_null(Buffer *buffer, const char *text) {
    if (text) add_json_string(buffer, text);
    else add_text(buffer, "null");
}

static int append_record(const char *session, Buffer *record) {
    add_text(record, "}\n");
    char *path = format("%s/%s", session, DF_VU_JOURNAL);
    int descriptor = open(path, O_WRONLY | O_APPEND | O_CREAT | O_CLOEXEC, 0644);
    free(path);
    if (descriptor < 0) return -1;
    ssize_t written = write(descriptor, record->data, record->length);
    close(descriptor);
    return written == (ssize_t)record->length ? 0 : -1;
}

/* --- the environment ------------------------------------------------------------------------ */

typedef struct {
    char **entries; /* NULL-terminated, each NAME=VALUE */
    size_t count, capacity;
} Environment;

static size_t name_length(const char *entry) {
    const char *equals = strchr(entry, '=');
    return equals ? (size_t)(equals - entry) : strlen(entry);
}

static ssize_t find_variable(const Environment *environment, const char *name) {
    size_t length = strlen(name);
    for (size_t index = 0; index < environment->count; index++) {
        const char *entry = environment->entries[index];
        if (name_length(entry) == length && strncmp(entry, name, length) == 0) return (ssize_t)index;
    }
    return -1;
}

static const char *get_variable(const Environment *environment, const char *name) {
    ssize_t index = find_variable(environment, name);
    return index < 0 ? NULL : environment->entries[index] + strlen(name) + 1;
}

static Environment empty_environment(void) {
    Environment environment = {calloc(64, sizeof(char *)), 0, 64};
    if (!environment.entries) abort();
    return environment;
}

static void append_entry(Environment *environment, char *entry) {
    if (environment->count + 2 > environment->capacity) {
        environment->capacity *= 2;
        environment->entries = realloc(environment->entries, environment->capacity * sizeof *environment->entries);
        if (!environment->entries) abort();
    }
    environment->entries[environment->count++] = entry;
    environment->entries[environment->count] = NULL;
}

static void set_variable(Environment *environment, const char *name, const char *value) {
    char *entry = format("%s=%s", name, value);
    ssize_t index = find_variable(environment, name);
    if (index >= 0) environment->entries[index] = entry;
    else append_entry(environment, entry);
}

static void remove_variable(Environment *environment, const char *name) {
    ssize_t index = find_variable(environment, name);
    if (index < 0) return;
    memmove(environment->entries + index, environment->entries + index + 1,
            (environment->count - (size_t)index) * sizeof *environment->entries);
    environment->count--;
}

/* This process's environment without the session's variables, the first of a repeated name kept. */
static Environment inherited_environment(void) {
    Environment environment = empty_environment();
    for (char **entry = environ; *entry; entry++) {
        if (!strchr(*entry, '=') || strncmp(*entry, DF_VU_VARIABLE_PREFIX, strlen(DF_VU_VARIABLE_PREFIX)) == 0) continue;
        char *name = strndup(*entry, name_length(*entry));
        if (find_variable(&environment, name) < 0) append_entry(&environment, *entry);
        free(name);
    }
    return environment;
}

static int by_name(const void *left, const void *right) {
    const char *a = *(char *const *)left, *b = *(char *const *)right;
    size_t a_length = name_length(a), b_length = name_length(b);
    int compared = memcmp(a, b, a_length < b_length ? a_length : b_length);
    if (compared != 0) return compared;
    return a_length < b_length ? -1 : a_length > b_length;
}

/* --- the client conf (units/client_setup.py) ------------------------------------------------- */

typedef struct {
    const char *name, *value;
} Pair;

typedef struct {
    Buffer bytes;
    const char *root, *policy, *retry, *canary_failed, *not_tracing;
    Pair *fixed, *strace_env;
    const char **removed, **never_trace, **off_classes, **unobserved_classes, **strace_args, **second_roots;
    size_t fixed_count, strace_env_count, removed_count, never_trace_count, off_class_count, unobserved_class_count,
        strace_arg_count, second_root_count;
} Conf;

static int conf_arity(const char *tag) {
    static const char *const one[] = {"root", "retry", "canary_failed", "policy", "remove", "never_trace",
                                      "off_class", "unobserved_class", "second_root", "strace_arg", "not_tracing"};
    for (size_t index = 0; index < sizeof one / sizeof *one; index++)
        if (strcmp(tag, one[index]) == 0) return 1;
    return strcmp(tag, "fix") == 0 || strcmp(tag, "strace_env") == 0 ? 2 : -1;
}

static void keep_field(Conf *conf, const char *tag, const char *const values[2]) {
    if (strcmp(tag, "root") == 0) conf->root = values[0];
    else if (strcmp(tag, "retry") == 0) conf->retry = values[0];
    else if (strcmp(tag, "canary_failed") == 0) conf->canary_failed = values[0];
    else if (strcmp(tag, "policy") == 0) conf->policy = values[0];
    else if (strcmp(tag, "not_tracing") == 0) conf->not_tracing = values[0];
    else if (strcmp(tag, "remove") == 0) conf->removed[conf->removed_count++] = values[0];
    else if (strcmp(tag, "never_trace") == 0) conf->never_trace[conf->never_trace_count++] = values[0];
    else if (strcmp(tag, "off_class") == 0) conf->off_classes[conf->off_class_count++] = values[0];
    else if (strcmp(tag, "unobserved_class") == 0) conf->unobserved_classes[conf->unobserved_class_count++] = values[0];
    else if (strcmp(tag, "strace_arg") == 0) conf->strace_args[conf->strace_arg_count++] = values[0];
    else if (strcmp(tag, "second_root") == 0) conf->second_roots[conf->second_root_count++] = values[0];
    else if (strcmp(tag, "fix") == 0) conf->fixed[conf->fixed_count++] = (Pair){values[0], values[1]};
    else if (strcmp(tag, "strace_env") == 0) conf->strace_env[conf->strace_env_count++] = (Pair){values[0], values[1]};
}

/* The conf at *path*, or -1 when it is not one whole conf. */
static int read_conf(const char *path, Conf *conf) {
    memset(conf, 0, sizeof *conf);
    if (read_file(path, &conf->bytes) != 0) return -1;
    size_t version = strlen(DF_VU_CONF_VERSION);
    char *data = conf->bytes.data, *end = data + conf->bytes.length;
    if (conf->bytes.length <= version || memcmp(data, DF_VU_CONF_VERSION, version) != 0 || end[-1] != '\0') return -1;
    size_t tokens = 0;
    for (char *at = data + version; at < end; at++) tokens += *at == '\0';
    conf->fixed = calloc(tokens, sizeof *conf->fixed);
    conf->strace_env = calloc(tokens, sizeof *conf->strace_env);
    conf->removed = calloc(tokens, sizeof *conf->removed);
    conf->never_trace = calloc(tokens, sizeof *conf->never_trace);
    conf->off_classes = calloc(tokens, sizeof *conf->off_classes);
    conf->unobserved_classes = calloc(tokens, sizeof *conf->unobserved_classes);
    conf->strace_args = calloc(tokens, sizeof *conf->strace_args);
    conf->second_roots = calloc(tokens, sizeof *conf->second_roots);
    for (char *at = data + version; at < end;) {
        const char *tag = at;
        at += strlen(at) + 1;
        if (strcmp(tag, DF_VU_FIELDS_END) == 0) {
            int tracing = conf->strace_arg_count > 0;
            return at == end && conf->root && conf->policy && conf->retry && conf->canary_failed &&
                   tracing != (conf->not_tracing != NULL) ? 0 : -1;
        }
        int arity = conf_arity(tag);
        const char *values[2] = {NULL, NULL};
        if (arity < 0) return -1;
        for (int index = 0; index < arity; index++) {
            if (at >= end) return -1;
            values[index] = at;
            at += strlen(at) + 1;
        }
        keep_field(conf, tag, values);
    }
    return -1;
}

/* client_setup.py::fnv1a_hex of *text*'s bytes: a policy path's conf name, a unit's decision directory. */
static void fnv_key(const char *text, char key[17]) {
    uint64_t hash = DF_VU_FNV_OFFSET;
    for (const unsigned char *at = (const unsigned char *)text; *at; at++) {
        hash ^= *at;
        hash *= DF_VU_FNV_PRIME;
    }
    snprintf(key, 17, "%016llx", (unsigned long long)hash);
}

/* Runs `DF_VU_PYTHON -E DF_VU_ENTRY <arguments>` with its output on stderr; 0 when it exits 0.
   *deadline* seconds, when not 0, end it by SIGALRM. */
static int call_entry(char *const arguments[], unsigned deadline) {
    pid_t pid = fork();
    if (pid < 0) return -1;
    if (pid == 0) {
        dup2(STDERR_FILENO, STDOUT_FILENO);
        size_t count = 0;
        while (arguments[count]) count++;
        char **argv = calloc(count + 4, sizeof *argv);
        argv[0] = DF_VU_PYTHON;
        argv[1] = "-E";
        argv[2] = DF_VU_ENTRY;
        memcpy(argv + 3, arguments, count * sizeof *argv);
        if (deadline) alarm(deadline);
        execv(DF_VU_PYTHON, argv);
        _exit(127);
    }
    int status;
    while (waitpid(pid, &status, 0) < 0)
        if (errno != EINTR) return -1;
    return WIFEXITED(status) && WEXITSTATUS(status) == 0 ? 0 : -1;
}

static int prepare(const char *session, const char *policy) {
    char *arguments[] = {"prepare", "--session", (char *)session, "--policy", (char *)policy, "--shim", DF_VU_SHIM,
                         NULL};
    return call_entry(arguments, 0);
}

/* Journals that the run of *unit* waits for prepare (journal.py::Preparing): its runner may stop it there,
   since the first prepare of a session runs its canary when one is due. */
static void append_preparing(const char *session, const char *unit) {
    Buffer record = {0};
    add_text(&record, "{\"record\":\"preparing\",\"test_unit\":");
    add_json_string(&record, unit);
    append_record(session, &record);
}

/* The session's conf for *policy*, which the run of *unit* needs, prepared once more when it is missing or
   names other policy bytes; -1 with *why* set when there is none. */
static int current_conf(const char *session, const char *unit, const char *policy, const char *key, Conf *conf,
                        const char **why) {
    Buffer bytes = {0};
    if (read_file(policy, &bytes) != 0) {
        *why = "the policy file cannot be read";
        return -1;
    }
    char *path = format("%s/%s/%s", session, DF_VU_CLIENT_DIR, key);
    for (int attempt = 0; attempt < 2; attempt++) {
        if (read_conf(path, conf) == 0 && strlen(conf->policy) == bytes.length &&
            memcmp(conf->policy, bytes.data, bytes.length) == 0)
            return 0;
        if (attempt > 0) break;
        append_preparing(session, unit);
        if (prepare(session, policy) != 0) {
            *why = "prepare failed";
            return -1;
        }
    }
    *why = "prepare wrote no conf for the policy's current bytes";
    return -1;
}

/* --- run ------------------------------------------------------------------------------------ */

typedef struct {
    const char *unit_class, *unit, *policy;
    long attempt;
    int has_limit;
    double limit_seconds;
    const char **outputs;
    size_t output_count;
    char **argv; /* the test's, NULL-terminated */
} Options;

static const char *take_option(Options *options, const char *option, const char *value) {
    char *end;
    errno = 0;
    if (!value) return "an option has no value";
    if (strcmp(option, "--class") == 0) options->unit_class = value;
    else if (strcmp(option, "--unit") == 0) options->unit = value;
    else if (strcmp(option, "--policy") == 0) options->policy = value;
    else if (strcmp(option, "--output") == 0) options->outputs[options->output_count++] = value;
    else if (strcmp(option, "--attempt") == 0) {
        options->attempt = strtol(value, &end, 10);
        if (errno || end == value || *end || options->attempt < 1) return "--attempt is not a number >= 1";
    } else if (strcmp(option, "--limit") == 0) {
        options->limit_seconds = strtod(value, &end);
        options->has_limit = 1;
        if (errno || end == value || *end || !isfinite(options->limit_seconds) || options->limit_seconds < 0)
            return "--limit is not a number of seconds >= 0";
    } else return "an unknown option";
    return NULL;
}

static const char *checked(const Options *options) {
    if (!options->argv[0]) return "no command after --";
    if (!options->unit_class || !options->unit || !options->unit[0] || !options->attempt || !options->policy)
        return "--class, --unit, --attempt and --policy are required";
    for (const char *name = DF_VU_CLASSES; *name; name += strlen(name) + 1) /* documents.py::TestUnitClass */
        if (strcmp(options->unit_class, name) == 0) return NULL;
    return "--class names no class";
}

/* The options up to --, and the command after it; the command is found even when an option is
   wrong, so a fault can still run it. */
static const char *parse_options(int argc, char **argv, Options *options) {
    memset(options, 0, sizeof *options);
    options->outputs = calloc((size_t)argc, sizeof *options->outputs);
    for (int index = 2; index < argc; index += 2) {
        if (strcmp(argv[index], "--") == 0) {
            options->argv = argv + index + 1;
            return checked(options);
        }
        const char *why = take_option(options, argv[index], index + 1 < argc ? argv[index + 1] : NULL);
        if (why) {
            for (int rest = index; rest < argc && !options->argv; rest++)
                if (strcmp(argv[rest], "--") == 0) options->argv = argv + rest + 1;
            return why;
        }
    }
    return "no -- before the command";
}

/* Execs *argv* searched on *environment*'s PATH, with that environment; on failure exits as a shell would. */
static void exec_test(char **argv, const Environment *environment) {
    environ = environment->entries;
    execvp(argv[0], argv);
    int code = errno == ENOENT ? 127 : 126;
    fprintf(stderr, "df_verify_units_client: cannot exec %s: %s\n", argv[0], strerror(errno));
    _exit(code);
}

/* What a fault before the fork needs: the journal to note it in, the unit, and the command to run. */
static const char *fault_session, *fault_unit;
static char **fault_argv;

/* A fault of the cache's own, journalled when the journal can be written. */
static void journal_fault(const char *reason) {
    if (!fault_session) return;
    Buffer record = {0};
    add_text(&record, "{\"record\":\"fault\",\"test_unit\":");
    add_json_text_or_null(&record, fault_unit);
    add_text(&record, ",\"reason\":");
    add_json_string(&record, reason);
    append_record(fault_session, &record);
}

/* A fault before the test starts: journalled when the journal can be written, then the test runs
   untraced, as given, without the session's variables. */
static void fallback(const char *reason) {
    fprintf(stderr, "df_verify_units_client: %s; the test runs untraced\n", reason);
    journal_fault(reason);
    if (!fault_argv || !fault_argv[0]) exit(2);
    Environment environment = inherited_environment();
    exec_test(fault_argv, &environment);
}

static char *absolute(const char *path, const char *cwd) {
    return path[0] == '/' ? strdup(path) : format("%s/%s", cwd, path);
}

typedef struct {
    const Conf *conf;
    const char *cwd, *session, *policy_key, *unit_dir_name, *unit_dir, *unit_temp;
    const char *untraced; /* journal.py::UntracedReason, or NULL: traced */
    char **outputs; /* absolute */
    Options options;
} Unit;

/* *value* with *top* at its start replaced by the checkout placeholder, when it is *top* or lies
   beneath it; NULL otherwise. */
static char *beneath_checkout(const char *value, const char *top) {
    size_t length = strlen(top);
    if (strncmp(value, top, length) != 0 || (value[length] != '\0' && value[length] != '/')) return NULL;
    return format("%s%s", DF_VU_CHECKOUT_PLACEHOLDER, value + length);
}

/* *value* as the command file keeps it: the unit's temporary directory and each output as
   placeholders, then a value at or beneath a second root or the root as the checkout placeholder
   plus the rest. Second roots come first, as observations.py::CheckoutRoots.stored maps them. */
static char *canonical(const Unit *unit, const char *value) {
    if (strcmp(value, unit->unit_temp) == 0) return strdup(DF_VU_UNIT_TEMP_PLACEHOLDER);
    for (size_t index = 0; index < unit->options.output_count; index++)
        if (strcmp(value, unit->options.outputs[index]) == 0 || strcmp(value, unit->outputs[index]) == 0)
            return format("%s%zu%s", DF_VU_OUTPUT_PLACEHOLDER_PREFIX, index + 1, DF_VU_OUTPUT_PLACEHOLDER_SUFFIX);
    for (size_t index = 0; index < unit->conf->second_root_count; index++) {
        char *mapped = beneath_checkout(value, unit->conf->second_roots[index]);
        if (mapped) return mapped;
    }
    char *mapped = beneath_checkout(value, unit->conf->root);
    return mapped ? mapped : strdup(value);
}

static void add_field(Buffer *buffer, const char *tag, int count, ...) {
    add(buffer, tag, strlen(tag) + 1);
    va_list values;
    va_start(values, count);
    for (int index = 0; index < count; index++) {
        const char *value = va_arg(values, const char *);
        add(buffer, value, strlen(value) + 1);
    }
    va_end(values);
}

static void add_affinity(Buffer *command) {
    for (int size = 1024; size <= (1 << 20); size *= 2) {
        cpu_set_t *set = CPU_ALLOC(size);
        size_t bytes = CPU_ALLOC_SIZE(size);
        if (!set) return;
        if (sched_getaffinity(0, bytes, set) == 0) {
            for (int cpu = 0; cpu < size; cpu++) {
                if (!CPU_ISSET_S(cpu, bytes, set)) continue;
                char number[16];
                snprintf(number, sizeof number, "%d", cpu);
                add_field(command, "cpu", 1, number);
            }
            CPU_FREE(set);
            return;
        }
        CPU_FREE(set);
        if (errno != EINVAL) return;
    }
}

static void bound(char text[32], rlim_t value) {
    if (value == RLIM_INFINITY) snprintf(text, 32, "unlimited");
    else snprintf(text, 32, "%llu", (unsigned long long)value);
}

static void add_limits(Buffer *command) {
    static const struct {
        const char *name;
        int resource;
    } limits[] = { /* sorted by name, as collector.py::render_command sorts them */
        {"as", RLIMIT_AS}, {"core", RLIMIT_CORE}, {"cpu", RLIMIT_CPU}, {"data", RLIMIT_DATA},
        {"fsize", RLIMIT_FSIZE}, {"locks", RLIMIT_LOCKS}, {"memlock", RLIMIT_MEMLOCK},
        {"msgqueue", RLIMIT_MSGQUEUE}, {"nice", RLIMIT_NICE}, {"nofile", RLIMIT_NOFILE},
        {"nproc", RLIMIT_NPROC}, {"rss", RLIMIT_RSS}, {"rtprio", RLIMIT_RTPRIO}, {"rttime", RLIMIT_RTTIME},
        {"sigpending", RLIMIT_SIGPENDING}, {"stack", RLIMIT_STACK},
    };
    for (size_t index = 0; index < sizeof limits / sizeof *limits; index++) {
        struct rlimit limit;
        if (getrlimit(limits[index].resource, &limit) != 0) continue;
        char soft[32], hard[32];
        bound(soft, limit.rlim_cur);
        bound(hard, limit.rlim_max);
        add_field(command, "limit", 3, limits[index].name, soft, hard);
    }
}

/* The canonical command file's bytes (collector.py::render_command): argv, the start directory,
   the environment sorted by name, the processor count, the affinity and the limits. */
static Buffer render_command(const Unit *unit, const Environment *environment) {
    Buffer command = {0};
    add_text(&command, DF_VU_COMMAND_VERSION);
    for (char **argument = unit->options.argv; *argument; argument++) add_field(&command, "arg", 1, canonical(unit, *argument));
    add_field(&command, "cwd", 1, canonical(unit, unit->cwd));
    char **sorted = calloc(environment->count + 1, sizeof *sorted);
    memcpy(sorted, environment->entries, environment->count * sizeof *sorted);
    qsort(sorted, environment->count, sizeof *sorted, by_name);
    for (size_t index = 0; index < environment->count; index++) {
        char *name = strndup(sorted[index], name_length(sorted[index]));
        add_field(&command, "env", 2, name, canonical(unit, sorted[index] + strlen(name) + 1));
    }
    long cpus = sysconf(_SC_NPROCESSORS_ONLN);
    char count[24];
    snprintf(count, sizeof count, "%ld", cpus < 1 ? 1L : cpus);
    add_field(&command, "cpus", 1, count);
    add_affinity(&command);
    add_limits(&command);
    add_field(&command, DF_VU_FIELDS_END, 0);
    return command;
}

static int write_command(const Unit *unit, const Buffer *command) {
    char *path = format("%s/%s", unit->unit_dir, DF_VU_COMMAND_FILE);
    return write_file(path, command->data, command->length);
}

/* --- the decision (units/decide.py) ----------------------------------------------------------- */

typedef struct {
    Buffer bytes;
    const char *unit, *decision;
    long *outputs; /* the recorded outputs' indices, from 1 */
    size_t output_count;
} Held;

/* The held descriptor at *path*, or -1 when it is not one whole descriptor. */
static int read_held(const char *path, Held *held) {
    memset(held, 0, sizeof *held);
    if (read_file(path, &held->bytes) != 0) return -1;
    size_t version = strlen(DF_VU_HELD_VERSION);
    char *data = held->bytes.data, *end = data + held->bytes.length;
    if (held->bytes.length <= version || memcmp(data, DF_VU_HELD_VERSION, version) != 0 || end[-1] != '\0') return -1;
    held->outputs = calloc(held->bytes.length, sizeof *held->outputs);
    for (char *at = data + version; at < end;) {
        const char *tag = at;
        at += strlen(at) + 1;
        if (strcmp(tag, DF_VU_FIELDS_END) == 0) return at == end && held->unit && held->decision ? 0 : -1;
        if (at >= end) return -1;
        const char *value = at;
        at += strlen(at) + 1;
        if (strcmp(tag, "unit") == 0) held->unit = value;
        else if (strcmp(tag, "decision") == 0) held->decision = value;
        else if (strcmp(tag, "output") == 0) {
            char *after;
            errno = 0;
            long index = strtol(value, &after, 10);
            if (errno || after == value || *after || index < 1) return -1;
            held->outputs[held->output_count++] = index;
        } else return -1;
    }
    return -1;
}

/* Asks Python to decide *unit* of a class decided at run, within the call deadline. */
static int decide_unit(const Unit *unit, const char *policy) {
    char *arguments[] = {"decide", "--session", (char *)unit->session, "--class", (char *)unit->options.unit_class,
                         "--unit", (char *)unit->options.unit, "--policy", (char *)policy, NULL};
    return call_entry(arguments, DF_VU_CALL_DEADLINE_SECONDS);
}

/* The unit's decision directory, after deciding the unit when its class is decided at run and it
   has none; NULL when no decision applies (a later attempt, a session that runs everything because it
   is a retry or its canary failed, or a class that is off; the report gives such a unit the reason
   from decide.py::undecided). */
static char *decision_directory(const Unit *unit, const char *policy) {
    int class_off = unit->untraced && strcmp(unit->untraced, DF_VU_CLASS_OFF) == 0;
    int runs_everything = strcmp(unit->conf->retry, "1") == 0 || strcmp(unit->conf->canary_failed, "1") == 0;
    if (unit->options.attempt != 1 || runs_everything || class_off) return NULL;
    char key[17];
    fnv_key(unit->options.unit, key);
    char *directory = format("%s/%s/%s", unit->session, DF_VU_DECIDED_DIR, key);
    if (strcmp(unit->options.unit_class, DF_VU_DECIDED_AT_OPEN) != 0 && access(directory, F_OK) != 0 &&
        decide_unit(unit, policy) != 0)
        journal_fault("the decide call failed; the unit runs");
    return directory;
}

/* Whether *held*'s recorded outputs are each one this run was given, read into *contents*. */
static int read_recorded_outputs(const Unit *unit, const Held *held, const char *directory, Buffer *contents) {
    for (size_t index = 0; index < held->output_count; index++) {
        if ((size_t)held->outputs[index] > unit->options.output_count) return -1;
        char *path = format("%s/%s/%ld", directory, DF_VU_OUTPUTS_DIR, held->outputs[index]);
        int failed = read_file(path, &contents[index]);
        free(path);
        if (failed != 0) return -1;
    }
    return 0;
}

static long long now_ns(void) {
    struct timespec now;
    clock_gettime(CLOCK_REALTIME_COARSE, &now);
    return (long long)now.tv_sec * 1000000000LL + now.tv_nsec;
}

static int append_replayed(const Unit *unit) {
    Buffer record = {0};
    add_text(&record, "{\"record\":\"replayed\",\"test_unit\":");
    add_json_string(&record, unit->options.unit);
    add_text(&record, ",\"class\":");
    add_json_string(&record, unit->options.unit_class);
    add_format(&record, ",\"attempt\":%ld,\"started_ns\":%lld,\"pid\":%ld,\"policy_key\":", unit->options.attempt,
               now_ns(), (long)getpid());
    add_json_string(&record, unit->policy_key);
    return append_record(unit->session, &record);
}

/* Replays the held recording: the Replayed record first, so the journal has it before it takes
   effect, then each recorded output written to its path, then exit 0. Returns when it cannot
   begin, so the test runs; a failure after the record is journalled ends the call with 70. */
static void replay(const Unit *unit, const Held *held, const char *directory) {
    Buffer *contents = calloc(held->output_count + 1, sizeof *contents);
    if (read_recorded_outputs(unit, held, directory, contents) != 0) {
        journal_fault("a held recording's outputs cannot be read; the unit runs");
        return;
    }
    if (append_replayed(unit) != 0) return;
    for (size_t index = 0; index < held->output_count; index++) {
        const char *target = unit->outputs[held->outputs[index] - 1];
        if (write_file(target, contents[index].data, contents[index].length) != 0) {
            fprintf(stderr, "df_verify_units_client: cannot write the replayed output %s: %s\n", target, strerror(errno));
            journal_fault("a replayed output cannot be written");
            exit(70);
        }
    }
    rmdir(unit->unit_temp);
    exit(0);
}

static int append_entered(const Unit *unit, long long started_ns, const char *command_matched) {
    Buffer record = {0};
    add_text(&record, "{\"record\":\"entered\",\"test_unit\":");
    add_json_string(&record, unit->options.unit);
    add_text(&record, ",\"class\":");
    add_json_string(&record, unit->options.unit_class);
    add_format(&record, ",\"attempt\":%ld,\"limit_seconds\":", unit->options.attempt);
    if (unit->options.has_limit) add_format(&record, "%.17g", unit->options.limit_seconds);
    else add_text(&record, "null");
    add_text(&record, ",\"unit_dir\":");
    add_json_string(&record, unit->unit_dir_name);
    add_text(&record, ",\"policy_key\":");
    add_json_string(&record, unit->policy_key);
    add_text(&record, ",\"untraced_reason\":");
    add_json_text_or_null(&record, unit->untraced);
    add_format(&record, ",\"started_ns\":%lld,\"pid\":%ld,\"cwd\":", started_ns, (long)getpid());
    add_json_string(&record, unit->cwd);
    add_text(&record, ",\"unit_temp\":");
    add_json_string(&record, unit->unit_temp);
    add_text(&record, ",\"outputs\":[");
    for (size_t index = 0; index < unit->options.output_count; index++) {
        if (index) add_text(&record, ",");
        add_json_string(&record, unit->outputs[index]);
    }
    add_format(&record, "],\"command_matched\":%s", command_matched);
    return append_record(unit->session, &record);
}

static void add_ending(Buffer *record, int status, int stopped) {
    if (WIFSIGNALED(status)) add_format(record, ",\"exit_code\":null,\"signal\":%d", WTERMSIG(status));
    else add_format(record, ",\"exit_code\":%d,\"signal\":null", WEXITSTATUS(status));
    add_format(record, ",\"stopped\":%s", stopped ? "true" : "false");
}

static void append_ended(const Unit *unit, int status, int stopped, double cpu_seconds, double wall_seconds) {
    Buffer record = {0};
    add_text(&record, "{\"record\":\"ended\",\"unit_dir\":");
    add_json_string(&record, unit->unit_dir_name);
    add_ending(&record, status, stopped);
    add_format(&record, ",\"cpu_seconds\":%.6f,\"wall_seconds\":%.6f", cpu_seconds, wall_seconds);
    append_record(unit->session, &record);
}

static void append_later_run_ended(const Unit *unit, int number, int status, int stopped, double wall_seconds) {
    Buffer record = {0};
    add_text(&record, "{\"record\":\"later_run_ended\",\"unit_dir\":");
    add_json_string(&record, unit->unit_dir_name);
    add_format(&record, ",\"number\":%d", number);
    add_ending(&record, status, stopped);
    add_format(&record, ",\"wall_seconds\":%.6f", wall_seconds);
    append_record(unit->session, &record);
}

/* strace's argv from the conf's template, each sentinel token filled in. */
static char **strace_argv(const Conf *conf, const Unit *unit, const Environment *environment) {
    size_t command_length = 0;
    while (unit->options.argv[command_length]) command_length++;
    char **argv = calloc(conf->strace_arg_count + command_length + 1, sizeof *argv);
    const char *preload = get_variable(environment, DF_VU_PRELOAD_ENV);
    size_t at = 0;
    for (size_t index = 0; index < conf->strace_arg_count; index++) {
        const char *token = conf->strace_args[index];
        if (strcmp(token, DF_VU_TRACE_TOKEN) == 0) argv[at++] = format("%s/%s", unit->unit_dir, DF_VU_TRACE_FILE);
        else if (strcmp(token, DF_VU_PRELOAD_TOKEN) == 0) argv[at++] = preload ? format("%s=%s", DF_VU_PRELOAD_ENV, preload) : DF_VU_PRELOAD_ENV;
        else if (strcmp(token, DF_VU_COMMAND_TOKEN) == 0)
            for (size_t argument = 0; argument < command_length; argument++) argv[at++] = unit->options.argv[argument];
        else argv[at++] = (char *)token;
    }
    return argv;
}

/* strace's own environment: the test's, with the conf's variables, the lock and CPU sentinels filled in. */
static Environment strace_environment(const Conf *conf, const Unit *unit, const Environment *test) {
    Environment environment = empty_environment();
    for (size_t index = 0; index < test->count; index++) append_entry(&environment, test->entries[index]);
    for (size_t index = 0; index < conf->strace_env_count; index++) {
        const char *value = conf->strace_env[index].value;
        if (strcmp(value, DF_VU_LOCK_TOKEN) == 0) value = format("%s/%s", unit->unit_dir, DF_VU_TRACE_LOCK);
        else if (strcmp(value, DF_VU_CPU_TOKEN) == 0) value = format("%s/%s", unit->unit_dir, DF_VU_TRACER_CPU);
        set_variable(&environment, conf->strace_env[index].name, value);
    }
    return environment;
}

static Environment test_environment(const Conf *conf, const char *unit_temp) {
    Environment environment = inherited_environment();
    for (size_t index = 0; index < conf->removed_count; index++) remove_variable(&environment, conf->removed[index]);
    for (size_t index = 0; index < conf->fixed_count; index++)
        set_variable(&environment, conf->fixed[index].name, conf->fixed[index].value);
    set_variable(&environment, "TMPDIR", unit_temp);
    set_variable(&environment, "PYTHONDONTWRITEBYTECODE", "1");
    return environment;
}

/* The unit's own temporary directory under the TMPDIR this process inherited, by its real path. */
static char *make_unit_temp(void) {
    const char *base = getenv("TMPDIR");
    char *template = format("%s/%sXXXXXX", base && base[0] == '/' ? base : DEFAULT_TEMP, DF_VU_UNIT_TEMP_PREFIX);
    if (!mkdtemp(template)) return NULL;
    char *real = realpath(template, NULL);
    return real ? real : template;
}

/* *path* made absolute, its directory by its real path when that directory exists. */
static char *output_path(const char *path, const char *cwd) {
    char *joined = absolute(path, cwd);
    char *slash = strrchr(joined, '/');
    *slash = '\0';
    char *directory = realpath(slash == joined ? "/" : joined, NULL);
    *slash = '/';
    if (!directory) return joined;
    char *resolved = format("%s%s", strcmp(directory, "/") == 0 ? "" : directory, slash);
    free(directory);
    return resolved;
}

static char *output_copy(const Unit *unit, size_t index) {
    return format("%s/%s/%zu", unit->unit_dir, DF_VU_OUTPUTS_DIR, index + 1);
}

/* Copies each output the test wrote into the unit's directory; -1 when one cannot be copied. */
static int copy_outputs(const Unit *unit) {
    int result = 0;
    char *directory = format("%s/%s", unit->unit_dir, DF_VU_OUTPUTS_DIR);
    for (size_t index = 0; index < unit->options.output_count; index++) {
        if (access(unit->outputs[index], F_OK) != 0) continue;
        mkdir(directory, 0755);
        char *copy = output_copy(unit, index);
        if (copy_file(unit->outputs[index], copy) != 0) result = -1;
        free(copy);
    }
    free(directory);
    return result;
}

static double seconds(struct timeval value) { return (double)value.tv_sec + (double)value.tv_usec / 1e6; }

static double elapsed(struct timespec since) {
    struct timespec now;
    clock_gettime(CLOCK_MONOTONIC, &now);
    return (double)(now.tv_sec - since.tv_sec) + (double)(now.tv_nsec - since.tv_nsec) / 1e9;
}

/* Ends this process as the test ended: its exit code, or its fatal signal, re-raised without a core. */
static void exit_as(int status) {
    if (WIFSIGNALED(status)) {
        int signo = WTERMSIG(status);
        struct rlimit no_core = {0, 0};
        setrlimit(RLIMIT_CORE, &no_core);
        signal(signo, SIG_DFL);
        sigset_t only;
        sigemptyset(&only);
        sigaddset(&only, signo);
        sigprocmask(SIG_UNBLOCK, &only, NULL);
        raise(signo);
        _exit(128 + signo);
    }
    exit(WIFEXITED(status) ? WEXITSTATUS(status) : 1);
}

/* Why a unit runs untraced: its class is off, no recording could be made of it, the offline lane records
   its class, or there is no tracer. */
static const char *untraced_reason(const Options *options, const Conf *conf) {
    for (size_t index = 0; index < conf->off_class_count; index++)
        if (strcmp(options->unit_class, conf->off_classes[index]) == 0) return DF_VU_CLASS_OFF;
    if (options->attempt > 1) return DF_VU_LATER_ATTEMPT;
    if (strcmp(conf->retry, "1") == 0) return DF_VU_RETRY;
    if (strcmp(conf->canary_failed, "1") == 0) return DF_VU_CANARY_FAILED;
    for (size_t index = 0; index < conf->never_trace_count; index++)
        if (strcmp(options->unit, conf->never_trace[index]) == 0) return DF_VU_NEVER_TRACE;
    for (size_t index = 0; index < conf->unobserved_class_count; index++)
        if (strcmp(options->unit_class, conf->unobserved_classes[index]) == 0) return DF_VU_OFFLINE;
    return conf->not_tracing ? DF_VU_NO_TRACER : NULL;
}

/* Whether a later run of *unit* would be observed, as each must be to say anything: the first attempt was,
   or it was not only because the offline lane records its class. */
static int later_runs_observed(const Unit *unit) {
    return !unit->untraced || (strcmp(unit->untraced, DF_VU_OFFLINE) == 0 && !unit->conf->not_tracing);
}

/* Kills this process when *parent*, which started it, ends, or now when that has ended already. */
static void end_with(pid_t parent) {
    prctl(PR_SET_PDEATHSIG, SIGKILL);
    if (getppid() != parent) _exit(127);
}

static const int FORWARDED[] = {SIGTERM, SIGINT, SIGHUP, SIGQUIT};
#define FORWARDED_COUNT (sizeof FORWARDED / sizeof *FORWARDED)
/* The signal that stopped this client, and where to pass one on: the running test's pid, a later
   run's process group as a negative number, or 0 while neither runs. */
static volatile sig_atomic_t stopped_by, test_pid;
/* Which of FORWARDED this process handles; the others it was started ignoring. */
static int handled[FORWARDED_COUNT];

static void forward(int signo) {
    stopped_by = signo;
    if (test_pid != 0) kill((pid_t)test_pid, signo);
}

/* Passes each forwarded signal this process does not ignore on to the test; an ignored one stays
   ignored, so the test inherits it so. */
static void install_forwarding(void) {
    for (size_t index = 0; index < FORWARDED_COUNT; index++) {
        struct sigaction current, action;
        sigaction(FORWARDED[index], NULL, &current);
        handled[index] = current.sa_handler != SIG_IGN;
        if (!handled[index]) continue;
        memset(&action, 0, sizeof action);
        action.sa_handler = forward;
        sigemptyset(&action.sa_mask);
        sigaction(FORWARDED[index], &action, NULL);
    }
}

static void reset_forwarding(void) {
    for (size_t index = 0; index < FORWARDED_COUNT; index++)
        if (handled[index]) signal(FORWARDED[index], SIG_DFL);
}

/* Holds the forwarded signals back, and gives the mask to restore. */
static sigset_t block_forwarded(void) {
    sigset_t forwarded, previous;
    sigemptyset(&forwarded);
    for (size_t index = 0; index < FORWARDED_COUNT; index++) sigaddset(&forwarded, FORWARDED[index]);
    sigprocmask(SIG_BLOCK, &forwarded, &previous);
    return previous;
}

/* --- the later runs (units/later_runs.py) ------------------------------------------------------ */

/* A failed first attempt that is run again: its unit, when this client began it, how long it took, and
   whether copy_outputs has every output it wrote. */
typedef struct {
    const Unit *unit;
    struct timespec began;
    double seconds;
    int outputs_copied;
} FailedAttempt;

/* What the first attempt left at each output, with st_mode 0 for one it never wrote; NULL when there is
   no memory for it. */
static struct stat *outputs_left(const Unit *unit) {
    struct stat *left = calloc(unit->options.output_count + 1, sizeof *left);
    for (size_t index = 0; left && index < unit->options.output_count; index++)
        if (stat(unit->outputs[index], &left[index]) != 0) left[index].st_mode = 0;
    return left;
}

/* Whether *path* is still what *left* says: every change to a file gives it a new st_ctim. */
static int is_as_left(const char *path, const struct stat *left) {
    struct stat now;
    if (stat(path, &now) != 0) return left->st_mode == 0;
    return now.st_dev == left->st_dev && now.st_ino == left->st_ino &&
           now.st_ctim.tv_sec == left->st_ctim.tv_sec && now.st_ctim.tv_nsec == left->st_ctim.tv_nsec;
}

/* Makes *output* what *left* says again: *copy*'s content with the mode and times it had, or no file. */
static int put_back(const char *output, const char *copy, const struct stat *left) {
    if (is_as_left(output, left)) return 0;
    unlink(output);
    if (left->st_mode == 0) return access(output, F_OK) != 0 ? 0 : -1;
    const struct timespec times[2] = {left->st_atim, left->st_mtim};
    return copy_file(copy, output) == 0 && chmod(output, left->st_mode & 07777) == 0 &&
           utimensat(AT_FDCWD, output, times, 0) == 0 ? 0 : -1;
}

/* Makes each output what *left* says again, from the copies in the unit's directory: a file kept beside
   the output is one a later run could list or remove. -1 when one cannot be put back. */
static int put_outputs_back(const Unit *unit, const struct stat *left) {
    int result = 0;
    for (size_t index = 0; index < unit->options.output_count; index++) {
        char *copy = output_copy(unit, index);
        if (put_back(unit->outputs[index], copy, &left[index]) != 0) result = -1;
        free(copy);
    }
    return result;
}

/* Removes every output, so that a later run finds none; -1 when one is still there. */
static int remove_outputs(const Unit *unit) {
    for (size_t index = 0; index < unit->options.output_count; index++)
        if (unlink(unit->outputs[index]) != 0 && access(unit->outputs[index], F_OK) == 0) return -1;
    return 0;
}

/* Asks Python whether the later run *number*, whose temporary directory is *unit_temp*, is made. */
static int ask_for_later_run(const FailedAttempt *first, const char *unit_temp, int number) {
    const Unit *unit = first->unit;
    char *arguments[] = {
        "later-run", "--session", (char *)unit->session, "--unit", (char *)unit->options.unit,
        "--unit-dir", (char *)unit->unit_dir_name, "--unit-temp", (char *)unit_temp, "--number", format("%d", number),
        "--first-seconds", format("%.6f", first->seconds), "--elapsed", format("%.6f", elapsed(first->began)),
        unit->options.has_limit ? "--limit" : NULL, format("%.17g", unit->options.limit_seconds), NULL,
    };
    return call_entry(arguments, DF_VU_CALL_DEADLINE_SECONDS);
}

/* The seconds the later run in *directory* may take; 0 when no such run was granted. */
static double granted_seconds(const char *directory) {
    Buffer text = {0};
    char *path = format("%s/%s", directory, DF_VU_LATER_LIMIT);
    double limit = read_file(path, &text) == 0 ? strtod(text.data, NULL) : 0;
    free(path);
    free(text.data);
    return isfinite(limit) && limit > 0 ? limit : 0;
}

static void open_onto(const char *path, int flags, int target) {
    int descriptor = open(path, flags, 0644);
    if (descriptor < 0 || dup2(descriptor, target) < 0) _exit(127);
    if (descriptor != target) close(descriptor);
}

/* Waits for *child*, which it leaves unreaped, until it ends, *limit* seconds have passed since *since*
   or a forwarded signal comes; whether the child ended. Those signals are blocked but for the wait
   itself, under *mask*, so none comes unnoticed between a look and the wait. */
static int ended_within(pid_t child, double limit, struct timespec since, const sigset_t *mask) {
    struct pollfd ended = {(int)syscall(SYS_pidfd_open, child, 0), POLLIN, 0};
    int ready = 0;
    while (ended.fd >= 0 && ready == 0 && !stopped_by) {
        double left = limit - elapsed(since);
        if (left <= 0) break;
        struct timespec timeout = {(time_t)left, (long)((left - (double)(time_t)left) * 1e9)};
        ready = ppoll(&ended, 1, &timeout, mask);
        if (ready < 0 && errno == EINTR) ready = 0;
    }
    if (ended.fd >= 0) close(ended.fd);
    return ready > 0;
}

/* Reaps every child that has ended, *leader*'s status into *status* when it is among them; whether no
   child is left. */
static int reap(pid_t leader, int *status) {
    for (;;) {
        int ended_as;
        pid_t ended = waitpid(-1, &ended_as, WNOHANG);
        if (ended < 0 && errno == EINTR) continue;
        if (ended <= 0) return ended < 0;
        if (ended == leader) *status = ended_as;
    }
}

/* Whether a tracer is attached to *pid*. */
static int is_traced(long pid) {
    static const char field[] = "\nTracerPid:";
    Buffer status = {0};
    char *path = format("/proc/%ld/status", pid);
    const char *found = read_file(path, &status) == 0 ? strstr(status.data, field) : NULL;
    int traced = found && strtol(found + strlen(field), NULL, 10) != 0;
    free(path);
    free(status.data);
    return traced;
}

/* Kills each child that is traced, or each of them when *untraced_too*. This process has one thread, so
   the kernel's list of that thread's children has them all. */
static void kill_children(int untraced_too) {
    Buffer children = {0};
    char *path = format("/proc/self/task/%ld/children", (long)getpid());
    if (read_file(path, &children) == 0) {
        char *end;
        for (char *at = children.data; *at; at = end) {
            long pid = strtol(at, &end, 10);
            if (end == at) break;
            if (pid > 0 && (untraced_too || is_traced(pid))) kill((pid_t)pid, SIGKILL);
        }
    }
    free(path);
    free(children.data);
}

/* Ends a later run: kills *leader*'s process group while the leader is unreaped, so its number cannot be
   another's yet, then this process's children until none is left. As a subreaper it is handed every
   process the run orphaned, whatever group that is in, so no child left is no process left. The run's
   tracer, the one process of it that is not traced, is spared for DF_VU_TRACER_WAIT_MS: with nothing
   left to trace it ends by itself, and killed first it would cut its trace short. -1 when some process
   is still there after DF_VU_LATER_OVERHEAD_MS; else 0, with the leader's *status*. */
static int stop_later_run(pid_t leader, int *status) {
    static const struct timespec pause = {0, 5000000};
    struct timespec since;
    clock_gettime(CLOCK_MONOTONIC, &since);
    kill(-leader, SIGKILL);
    while (!reap(leader, status)) {
        double waited_ms = elapsed(since) * 1e3;
        if (waited_ms > (double)DF_VU_LATER_OVERHEAD_MS) return -1;
        kill_children(waited_ms > (double)DF_VU_TRACER_WAIT_MS);
        nanosleep(&pause, NULL);
    }
    return 0;
}

/* Runs *unit*, a later run's copy of the first attempt's, traced and started as that was, except that it
   leads a process group of its own, reads /dev/null and prints into its own directory. At its limit, or
   when a signal stops this client, it is stopped. However it ended, every process it started has ended
   when this returns 1, and its end is journalled; 0 when that cannot be said, or it was not started. A
   strace that cannot be started ends the run: one that is not observed says nothing. */
static int perform_later_run(const Unit *unit, int number, double limit) {
    if (remove_outputs(unit) != 0) {
        journal_fault("an output cannot be removed for a later run; the unit is not run again");
        return 0;
    }
    Environment test = test_environment(unit->conf, unit->unit_temp);
    char **strace = strace_argv(unit->conf, unit, &test);
    Environment strace_env = strace_environment(unit->conf, unit, &test);
    char *printed = format("%s/%s", unit->unit_dir, DF_VU_LATER_OUTPUT);

    pid_t client = getpid();
    sigset_t previous = block_forwarded();
    struct timespec wall;
    clock_gettime(CLOCK_MONOTONIC, &wall);
    pid_t child = fork();
    if (child == 0) {
        setpgid(0, 0);
        end_with(client);
        reset_forwarding();
        sigprocmask(SIG_SETMASK, &previous, NULL);
        open_onto("/dev/null", O_RDONLY, STDIN_FILENO);
        open_onto(printed, O_WRONLY | O_CREAT | O_TRUNC, STDOUT_FILENO);
        dup2(STDOUT_FILENO, STDERR_FILENO);
        execve(strace[0], strace, strace_env.entries);
        _exit(127);
    }
    if (child < 0) {
        sigprocmask(SIG_SETMASK, &previous, NULL);
        journal_fault("a later run cannot be started: fork failed");
        return 0;
    }
    setpgid(child, child);
    test_pid = -child;
    int ended = ended_within(child, limit, wall, &previous);
    double wall_seconds = elapsed(wall);
    int status = 0;
    int stopped_whole = stop_later_run(child, &status) == 0;
    test_pid = 0;
    sigprocmask(SIG_SETMASK, &previous, NULL);
    if (stopped_whole) append_later_run_ended(unit, number, status, !ended || stopped_by != 0, wall_seconds);
    else journal_fault("a later run's processes cannot be ended; the unit is not run again");
    return stopped_whole;
}

/* Makes the later run *number* when Python grants it; whether another may be asked for. */
static int later_run(const FailedAttempt *first, int number) {
    char *unit_temp = make_unit_temp();
    if (!unit_temp) {
        journal_fault("a later run's temporary directory cannot be made");
        return 0;
    }
    Unit unit = *first->unit;
    unit.unit_temp = unit_temp;
    unit.unit_dir = format("%s/%s%d", first->unit->unit_dir, DF_VU_LATER_RUN_PREFIX, number);
    double limit = 0;
    if (ask_for_later_run(first, unit_temp, number) == 0) limit = granted_seconds(unit.unit_dir);
    else journal_fault("the later-run call failed; the unit is not run again");
    if (limit == 0 || stopped_by) {
        rmdir(unit_temp);
        return 0;
    }
    return perform_later_run(&unit, number, limit) && !stopped_by;
}

/* Runs a unit that failed although its recording held again, so that close can tell why (A8.6). The
   caller finds what the first failure left: its outputs, and no process of a later run. stop_later_run
   ends every child of this process, so one it was started with, a job of the shell that became this
   client, forbids the later runs. */
static void run_again(const FailedAttempt *first) {
    if (!reap(0, NULL)) {
        journal_fault("the client has a child it did not start; the unit is not run again");
        return;
    }
    if (prctl(PR_SET_CHILD_SUBREAPER, 1) != 0) {
        journal_fault("the client cannot be made a subreaper; the unit is not run again");
        return;
    }
    struct stat *left = first->outputs_copied ? outputs_left(first->unit) : NULL;
    if (!left) {
        journal_fault("an output cannot be kept for the caller; the unit is not run again");
        return;
    }
    for (int number = 1; number <= (int)DF_VU_LATER_RUNS && later_run(first, number); number++) continue;
    if (put_outputs_back(first->unit, left) != 0) journal_fault("an output the first failure left cannot be put back");
    free(left);
}

/* --- the first attempt -------------------------------------------------------------------------- */

static int run(int argc, char **argv) {
    struct timespec began;
    clock_gettime(CLOCK_MONOTONIC, &began);
    /* documents.py::STARTER_VARIABLE. A runner stops a client with its whole process group, so only one
       started in a process session of its own, as the canary's is, has to be told to end with its starter. */
    const char *starter = getenv(DF_VU_STARTER_VARIABLE);
    if (starter) end_with((pid_t)strtol(starter, NULL, 10));
    Unit unit = {0};
    const char *why = parse_options(argc, argv, &unit.options);
    fault_argv = unit.options.argv;
    fault_unit = unit.options.unit && unit.options.unit[0] ? unit.options.unit : NULL;
    if (why) fallback(why);
    unit.session = getenv(DF_VU_SESSION_VARIABLE);
    if (!unit.session || !unit.session[0]) fallback("no " DF_VU_SESSION_VARIABLE);
    fault_session = unit.session;
    unit.cwd = getcwd(NULL, 0);
    if (!unit.cwd) fallback("the working directory cannot be named");
    char *policy = absolute(unit.options.policy, unit.cwd);
    char key[17];
    fnv_key(policy, key);
    unit.policy_key = key;
    Conf conf;
    if (current_conf(unit.session, unit.options.unit, policy, key, &conf, &why) != 0) fallback(why);
    unit.conf = &conf;
    unit.untraced = untraced_reason(&unit.options, &conf);
    char *decided = decision_directory(&unit, policy);

    unit.unit_temp = make_unit_temp();
    if (!unit.unit_temp) fallback("the unit's temporary directory cannot be made");
    unit.outputs = calloc(unit.options.output_count + 1, sizeof *unit.outputs);
    for (size_t index = 0; index < unit.options.output_count; index++)
        unit.outputs[index] = output_path(unit.options.outputs[index], unit.cwd);
    Environment test = test_environment(&conf, unit.unit_temp);
    Buffer command = render_command(&unit, &test);

    Held held;
    const char *command_matched = "null";
    if (decided) {
        char *held_path = format("%s/%s", decided, DF_VU_HELD);
        if (read_held(held_path, &held) == 0 && strcmp(held.unit, unit.options.unit) == 0) {
            Buffer expected = {0};
            char *expected_path = format("%s/%s", decided, DF_VU_HELD_COMMAND);
            int matched = read_file(expected_path, &expected) == 0 && expected.length == command.length &&
                          memcmp(expected.data, command.data, command.length) == 0;
            command_matched = matched ? "true" : "false";
            if (matched && strcmp(held.decision, DF_VU_REPLAY) == 0) replay(&unit, &held, decided);
        }
    }

    char *units = format("%s/%s", unit.session, DF_VU_UNITS_DIR);
    if (mkdir(units, 0755) != 0 && errno != EEXIST) fallback("the session's units directory cannot be made");
    char *unit_dir = format("%s/%s", units, UNIT_DIR_TEMPLATE);
    if (!mkdtemp(unit_dir)) fallback("the unit's directory cannot be made");
    unit.unit_dir = unit_dir;
    unit.unit_dir_name = strrchr(unit_dir, '/') + 1;
    if (write_command(&unit, &command) != 0) fallback("the unit's command file cannot be written");
    if (append_entered(&unit, now_ns(), command_matched) != 0) fallback("the journal cannot be written");
    char **strace = unit.untraced ? NULL : strace_argv(&conf, &unit, &test);
    Environment strace_env = unit.untraced ? test : strace_environment(&conf, &unit, &test);

    sigset_t previous = block_forwarded();
    install_forwarding();
    struct timespec wall;
    clock_gettime(CLOCK_MONOTONIC, &wall);
    pid_t client = getpid();
    pid_t child = fork();
    if (child < 0) {
        reset_forwarding();
        sigprocmask(SIG_SETMASK, &previous, NULL);
        fallback("fork failed");
    }
    if (child == 0) {
        if (starter) end_with(client);
        reset_forwarding();
        sigprocmask(SIG_SETMASK, &previous, NULL);
        if (strace) {
            execve(strace[0], strace, strace_env.entries);
            char *mark = format("%s/%s", unit.unit_dir, DF_VU_UNTRACED_MARK);
            write_file(mark, "", 0);
        }
        exec_test(unit.options.argv, &test);
    }
    /* From here on a failure costs only the recording: the exit status is the test's. */
    test_pid = child;
    sigprocmask(SIG_SETMASK, &previous, NULL);
    int status;
    struct rusage usage;
    while (wait4(child, &status, 0, &usage) < 0)
        if (errno != EINTR) _exit(70);
    test_pid = 0;
    double wall_seconds = elapsed(wall);
    int outputs_copied = copy_outputs(&unit) == 0;
    append_ended(&unit, status, stopped_by != 0, seconds(usage.ru_utime) + seconds(usage.ru_stime), wall_seconds);
    if (status != 0 && later_runs_observed(&unit) && !stopped_by && strcmp(command_matched, "true") == 0)
        run_again(&(FailedAttempt){&unit, began, wall_seconds, outputs_copied});
    exit_as(status);
    return 1;
}

static void exec_entry(int argc, char **argv) {
    char **arguments = calloc((size_t)argc + 3, sizeof *arguments);
    arguments[0] = DF_VU_PYTHON;
    arguments[1] = "-E";
    arguments[2] = DF_VU_ENTRY;
    for (int index = 1; index < argc; index++) arguments[index + 2] = argv[index];
    execv(DF_VU_PYTHON, arguments);
    fprintf(stderr, "df_verify_units_client: cannot exec %s: %s\n", DF_VU_PYTHON, strerror(errno));
    exit(127);
}

int main(int argc, char **argv) {
    if (argc >= 2 && strcmp(argv[1], "run") == 0) return run(argc, argv);
    exec_entry(argc, argv);
    return 127;
}
