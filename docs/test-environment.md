# The environment a test runs in

A test is meant to depend on the code under test and on nothing of the
user's. Two parts of the process a test runs in are changing to make that so:
its working directory, and its home directory and git configuration. Each
change is built and switched off today; this page says what a test can rely
on now, what it will be able to rely on, and how to write a test that is
right under both.

## Working directory

- **Today** a test runs in whatever directory pytest was started from.
- **Will be** a fresh, empty temp directory of its own, made for each test and
  entered before the test's fixtures set up and left after they tear down. A
  test that writes a file by a relative path writes it there, and a test that
  reads a relative path finds nothing that was not put there.
- **Variable:** `DF_TEST_TEMP_WORKDIR=1` turns it on; `0` (the default) leaves
  it off. Any other value is a usage error.

## Home directory and git configuration

- **Today** a test sees the user's own home directory, and git reads the
  user's global configuration and the system's.
- **Will be**, for the whole test session and from before collection, so that
  a test module's import-time work is covered too. A conftest the test root
  loads first, and what it imports at the top, is imported before the mask
  and sees the real environment:
  - `HOME` and `XDG_CONFIG_HOME` point into an empty directory;
  - `GIT_CONFIG_GLOBAL` and `GIT_CONFIG_SYSTEM` point at an empty file, so git
    reports no configuration from outside the repository it runs in.
  - The locations `uv` needs (its interpreters, its cache and its user
    config) and rustup's home (its installed toolchains, `RUSTUP_HOME`) are
    read from the real environment first and handed on by name, so `uv run`
    and `cargo` inside a test still work.
- **Variable:** `DF_TEST_EMPTY_HOME=1` turns it on; `0` (the default) leaves
  it off. Any other value is a usage error.

Each test root's `conftest.py` arms both switches from its
`pytest_configure` through `df_test_environment.py::arm_test_environment`.

## Variables from a `.env` file

- **Today** no test of the `fused-memory`, `orchestrator` or repo-root suites
  (`tests/scripts/`, `scripts/tests/`, `tests/repo_guards/`) sees a value from
  the checkout's `.env`: their conftests switch python-dotenv off, and mem0's
  telemetry with it, before anything that loads a `.env` is imported. The other
  suites import nothing that loads one.
- The two go together: the checkout's `.env` is what sets
  `MEM0_TELEMETRY=false`, so a suite that refuses the `.env` has to set it
  itself, or mem0's telemetry turns on.
- The variables are `df_test_environment.py::HERMETIC_IMPORT_ENVIRON`. A new
  test root whose tests import `graphiti_core` or `mem0`, through
  `fused_memory` for example, puts them in `os.environ` the same way.
- A test of `.env` loading itself starts with
  `monkeypatch.delenv('PYTHON_DOTENV_DISABLED', raising=False)` and loads a
  file under its own `tmp_path`.

## Running your tests under both before the switches land

Prefix the per-package test command in `CONTRIBUTING.md` §3 (Tests) with the
variables, for example:

```bash
cd orchestrator && DF_TEST_TEMP_WORKDIR=1 DF_TEST_EMPTY_HOME=1 uv run pytest tests/
```

Set one alone to see which change a failure comes from. A test that passes
with both set, and without them, is right under either state of the switches.

## What breaks, and how to write it properly

- **A commit needs an identity.** With no global configuration there is no
  `user.name` or `user.email`. Set both in the test's own repository
  (`git config user.name ...`, `git config user.email ...`, or `-c` on the
  command), never rely on the user's.
- **Do not rely on `init.defaultBranch`.** A new repository's branch is
  whatever git's built-in default is. Pass `--initial-branch=<name>` to
  `git init`, or ask the repository for its branch, instead of assuming
  `main`.
- **Do not rely on a global ignore file.** Nothing outside the repository
  ignores any file; ignore rules a test needs go in the test's repository.
- **Do not rely on ssh,** on keys or `known_hosts` in the home directory, or on
  the agent CLI's settings. A test that needs a remote uses a local path or a
  stand-in.
- **Do not rely on a cache or configuration in the home directory** (npm's,
  pyright's, and so on). The home is empty at the start of the session; a
  test that needs such a directory makes it under its own temp directory and
  points the tool at it. That includes cargo's own home (`CARGO_HOME`: its
  registry cache and user config), which is not kept: a test's crates use path
  dependencies, or the test points `CARGO_HOME` at its own temp directory.
- **Open files by a path built from the test's own location,** such as
  `Path(__file__).parent / 'data.json'`, or from `tmp_path`, never by a
  relative path. The working directory is no longer the directory the test
  file or the repository sits in.

## When the switches land

Each switch lands as its own change, once a daily census of every module's
suite, run with both variables on, lists no failing test for it. The working
directory goes first; the home and git switch follows, judged on a census
taken after the first has landed. After a switch lands, the variable no
longer decides: the behaviour is on for every run, and a guard test keeps it
so.

A branch in flight does not meet a switch until its merge verify, which runs
the branch on top of main as it then is. A test that passed on the branch and
fails there only because a switch has since landed relied on the environment;
fix the test as above.
