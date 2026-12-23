"""Legacy ``scheduler_state`` DDL as each schema generation deployed it.

One home for the transcriptions that the RunStore migration tests and the
harness restore tests build legacy runs.db files from.
"""
from __future__ import annotations

# The scheduler_state DDL as deployed before task 4559 added ewa_value.
PRE_4559_SCHEDULER_STATE_DDL = (
    'CREATE TABLE IF NOT EXISTS scheduler_state ('
    '    project_id     TEXT PRIMARY KEY,'
    '    pause_reason   TEXT NOT NULL,'
    '    pause_at       TEXT NOT NULL,'
    '    set_by_run_id  TEXT NOT NULL'
    ')'
)

# The scheduler_state DDL as deployed after task 4559, before task 4686 added
# pause_class, hold_owner and expires_at.
PRE_4686_SCHEDULER_STATE_DDL = (
    'CREATE TABLE IF NOT EXISTS scheduler_state ('
    '    project_id     TEXT PRIMARY KEY,'
    '    pause_reason   TEXT NOT NULL,'
    '    pause_at       TEXT NOT NULL,'
    '    set_by_run_id  TEXT NOT NULL,'
    '    ewa_value      REAL'
    ')'
)

# The scheduler_state DDL as deployed after task 4686, before task 4691 keyed it
# on (project_id, pause_class).
PRE_4691_SCHEDULER_STATE_DDL = (
    'CREATE TABLE IF NOT EXISTS scheduler_state ('
    '    project_id     TEXT PRIMARY KEY,'
    '    pause_reason   TEXT NOT NULL,'
    '    pause_at       TEXT NOT NULL,'
    '    set_by_run_id  TEXT NOT NULL,'
    '    ewa_value      REAL,'
    '    pause_class    TEXT,'
    '    hold_owner     TEXT,'
    '    expires_at     TEXT'
    ')'
)
