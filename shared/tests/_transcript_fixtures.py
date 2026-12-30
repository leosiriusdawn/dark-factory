"""Transcript records and on-disk transcripts for the transcript suites.

One copy of the confirmed-background-launch shape (a ``run_in_background``
Bash call plus the ``user`` record in which the CLI reports having started it)
for every suite that builds a transcript ending on one, so a change to the
launch contract updates them all at once. Consumers import by bare module name
-- ``conftest.py`` prepends ``shared/tests`` to ``sys.path`` (same convention
as ``_measured_cli_results.py``). The leading underscore keeps pytest from
collecting this module as a test file.

Records mirror the on-disk transcript JSONL shape: an assistant record carries
its content blocks nested under ``record['message']['content']`` (the real CLI
shape) or flat under ``record['content']``.

ON-DISK TRANSCRIPTS.  ``write_transcript`` lays a record list down where the
CLI would, ``<config_dir>/projects/<project>/<session_id>.jsonl``, so a suite
exercises the real locator and reader instead of patching them.
``ObservedConfigDir`` is the config dir to pass when a suite must also see
the reads themselves: every transcript read globs its config dir exactly once,
so a callback run inside ``glob`` sees each read, on the thread doing it, and
can hold it or grow the transcript before the read happens.
"""

from __future__ import annotations

import json
from collections.abc import Callable, Iterable
from pathlib import Path


def assistant_record(blocks: list, *, nested: bool = True, model: str | None = None) -> dict:
    """An assistant transcript record wrapping *blocks*, served by *model* if given.

    ``nested=True`` → record['message']['content'] (real CLI shape).
    ``nested=False`` → flat record['content'].
    """
    fields: dict = {'content': blocks}
    if model is not None:
        fields['model'] = model
    if nested:
        return {'type': 'assistant', 'message': {'role': 'assistant', **fields}}
    return {'type': 'assistant', **fields}


def bash_launch(
    *,
    background: bool = True,
    command: str = 'sleep 9999',
    tool_id: str = 'toolu_1',
) -> dict:
    """A Bash tool_use block asking for ``run_in_background`` (unless
    ``background=False``), carrying the ``id`` its tool_result answers."""
    return {
        'type': 'tool_use',
        'id': tool_id,
        'name': 'Bash',
        'input': {'command': command, 'run_in_background': background},
    }


def bg_log_path(task_id: str = 'bz89cdzmh') -> str:
    """The CLI's background-output path shape: the task id is a substring of it."""
    return f'/tmp/claude-1000/-w-3639/sess/tasks/{task_id}.output'


def bg_launch_result(
    tool_id: str = 'toolu_1',
    task_id: str = 'bz89cdzmh',
    log_path: str | None = None,
    *,
    in_text: bool = True,
) -> dict:
    """The ``user`` tool_result record the CLI emits for a background launch.

    Mirrors the REAL shape sampled from ``~/.claude/projects/*/*.jsonl``: the
    record carries BOTH a structured ``toolUseResult.backgroundTaskId`` and a
    result-text sentence naming the output file.  ``in_text=False`` drops the
    sentence, and a *log_path* not containing *task_id* separates the two
    tokens, so the detector's two token-extraction sources can be exercised
    independently.
    """
    log_path = log_path if log_path is not None else bg_log_path(task_id)
    text = f'Command running in background with ID: {task_id}.'
    if in_text:
        text += (
            f' Output is being written to: {log_path}.'
            ' You will be notified when it completes.'
            ' To check interim output, use Read on that file path.'
        )
    return {
        'type': 'user',
        'message': {
            'role': 'user',
            'content': [
                {'type': 'tool_result', 'tool_use_id': tool_id, 'content': text},
            ],
        },
        'toolUseResult': {'stdout': '', 'backgroundTaskId': task_id},
    }


def confirmed_bash_launch(
    *,
    command: str = 'sleep 9999',
    tool_id: str = 'toolu_1',
    task_id: str = 'bz89cdzmh',
    nested: bool = True,
) -> list[dict]:
    """A CONFIRMED run_in_background launch: the call and the result in which
    the CLI reports having started it."""
    return [
        assistant_record([bash_launch(command=command, tool_id=tool_id)], nested=nested),
        bg_launch_result(tool_id=tool_id, task_id=task_id),
    ]


def write_transcript(
    config_dir: Path, session_id: str, records: Iterable[dict], *, project: str = 'p'
) -> Path:
    """Write *records*, one JSON object per line, as *session_id*'s transcript.

    The file is ``<config_dir>/projects/<project>/<session_id>.jsonl``, the
    location the transcript locator globs for; directories are created.
    """
    path = config_dir / 'projects' / project / f'{session_id}.jsonl'
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(''.join(json.dumps(r) + '\n' for r in records), encoding='utf-8')
    return path


def append_records(path: Path, records: Iterable[dict]) -> None:
    """Append *records* to the transcript at *path*, one JSON object per line."""
    with path.open('a', encoding='utf-8') as fh:
        for record in records:
            fh.write(json.dumps(record) + '\n')


_HOOK_ERRORS: list[Exception] = []


def take_hook_errors() -> list[Exception]:
    """Every exception an ``on_lookup`` hook has raised since the last call, then clear.

    A hook runs inside the locator's blanket ``except Exception``, which turns
    the exception into a None read with only a one-line WARNING. Without this
    record a broken hook would show up only as a wrong read count or a run held
    until its valve, never as its own traceback.
    """
    taken = list(_HOOK_ERRORS)
    _HOOK_ERRORS.clear()
    return taken


def assert_no_hook_errors() -> None:
    """Fail if an ``ObservedConfigDir`` hook raised since the last ``take_hook_errors``.

    A suite that drives reads through an observed config dir calls
    ``take_hook_errors()`` before each test and this after it (an autouse
    fixture), so the failure names the test whose hook raised.
    """
    errors = take_hook_errors()
    assert not errors, (
        f'an ObservedConfigDir hook raised; the locator swallowed it into a None '
        f'read, so the run did not see the transcript the test meant: {errors!r}'
    )


class ObservedConfigDir(type(Path())):
    """A config dir whose ``glob`` first calls ``on_lookup()`` on the calling thread.

    Every transcript read locates its file with exactly one ``config_dir.glob``,
    so one lookup is one read. The hook can record the thread, count the reads,
    hold a read, or append records the read will then see.

    An exception the hook raises is recorded (``take_hook_errors``) and then
    re-raised, so the locator under test sees it exactly as it would a failing
    glob. The locator swallows it into a None read, which is why it is
    recorded: ``assert_no_hook_errors`` fails a test whose hook raised.

    It subclasses ``type(Path())`` because direct ``Path`` subclassing needs
    Python 3.12 and this package supports 3.11. ``on_lookup`` defaults to None
    at class level, so paths derived from an observed dir (its children and
    glob results) are inert; ``observed_config_dir`` sets it on one instance.
    """

    on_lookup: Callable[[], None] | None = None

    def glob(self, *args, **kwargs):
        if self.on_lookup is not None:
            try:
                self.on_lookup()
            except Exception as exc:
                _HOOK_ERRORS.append(exc)
                raise
        return super().glob(*args, **kwargs)


def observed_config_dir(path: Path, on_lookup: Callable[[], None]) -> ObservedConfigDir:
    """*path* as an ``ObservedConfigDir`` that calls *on_lookup* before each glob."""
    observed = ObservedConfigDir(path)
    observed.on_lookup = on_lookup
    return observed
