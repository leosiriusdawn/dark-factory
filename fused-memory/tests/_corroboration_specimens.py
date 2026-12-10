"""Live corroboration-commentary edge facts, shared by every test of the commentary removal.

Each commentary constant is the fact of the live edge its comment names, copied
verbatim. `services/corroboration_commentary.py::is_corroboration_commentary`
must recognise all of them, and must not recognise HOLDING_FACT.
"""

#: autopilot_video edge 0611fb33.
MIGRATION_PREMISE_COMMENTARY = (
    "Task 652's open migration premise is corroborated by Task 655's fragmentation premise."
)

#: autopilot_video edge 8aafae39, whose exact duplicate 28b95c1a the same write minted.
DUPLICATE_NODE_COMMENTARY = (
    "Task 655's fragmentation premise is corroborated by the duplicate node "
    "'autopilot_video task 452'."
)

#: dark_factory edge 7eee653d, which spells its task references as task_id fields.
TASK_ID_FINDING_COMMENTARY = (
    "The task_id '3105' corroborates the finding related to task_id '5080'."
)

#: Constructed: a domain fact that names the same tasks as the commentary but asserts no corroboration.
HOLDING_FACT = 'Task 655 merges the task 452 duplicate into the canonical node.'
