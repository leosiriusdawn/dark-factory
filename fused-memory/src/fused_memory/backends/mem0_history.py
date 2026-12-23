"""Erase a mem0 record's prior texts from mem0's SQLite history DB, so a redaction leaves the removed text nowhere on disk."""

import sqlite3
from pathlib import Path

#: mem0's MemoryConfig.history_db_path for a history private to one mem0
#: connection; it never reaches disk.
IN_MEMORY_HISTORY_DB = ':memory:'

_ERASE_ALL_BUT_KEPT = """
    UPDATE history
       SET old_memory = CASE WHEN old_memory = :keep THEN old_memory END,
           new_memory = CASE WHEN new_memory = :keep THEN new_memory END
     WHERE memory_id = :memory_id
       AND ((old_memory IS NOT NULL AND old_memory != :keep)
            OR (new_memory IS NOT NULL AND new_memory != :keep))
"""


class HistoryEraseFailed(RuntimeError):
    """The history erase did not finish. It is idempotent, so repeating it finishes the job."""

    def __init__(self, memory_id: str, history_db_path: str, cause: BaseException) -> None:
        super().__init__(
            f'erasing the history texts of mem0 record {memory_id!r} from {history_db_path!r} '
            f'failed ({type(cause).__name__}: {cause}); the erase is idempotent, so repeating '
            'the same redaction finishes it'
        )
        self.memory_id = memory_id
        self.history_db_path = history_db_path


def erase_history_text(history_db_path: str, memory_id: str, *, keep: str) -> int:
    """NULL every text of *memory_id*'s history rows other than *keep*; return the rows changed.

    Freed bytes are zeroed (secure_delete), and a missing file is an error, never created.
    """
    if history_db_path == IN_MEMORY_HISTORY_DB:
        return 0
    uri = f'{Path(history_db_path).resolve().as_uri()}?mode=rw'
    try:
        conn = sqlite3.connect(uri, uri=True)
    except sqlite3.Error as exc:
        raise HistoryEraseFailed(memory_id, history_db_path, exc) from exc
    try:
        conn.execute('PRAGMA secure_delete = ON')
        with conn:
            cursor = conn.execute(_ERASE_ALL_BUT_KEPT, {'keep': keep, 'memory_id': memory_id})
        return cursor.rowcount
    except sqlite3.Error as exc:
        raise HistoryEraseFailed(memory_id, history_db_path, exc) from exc
    finally:
        conn.close()
