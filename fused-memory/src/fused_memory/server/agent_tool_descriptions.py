"""The description each heavy fused-memory tool is listed with, as an agent reads it.

A tool registered with ``@mcp.tool(description=...)`` serves this text instead
of its docstring. The docstring stays the maintainer's account (rationale,
history, consumers); the text here is the call contract only: when to use the
tool, its arguments, its refusals and their fix, and what to do next. Its
served size is held by
``fused-memory/tests/test_fused_memory_tool_description_budget.py::FUSED_MEMORY_BUDGET``.

Each constant is written at column 0, so its served size does not depend on
docstring dedenting. Nothing here imports ``fused_memory.server.tools``.
"""

from __future__ import annotations

from shared.status_paging import STATUSES_SAFE_PAGE_SIZE

GET_STATUSES_DESCRIPTION = f"""\
Return a compact status map of a project's tasks, wrapped as {{'statuses': {{id: status}}}}. Use it instead of get_tasks when you only need statuses; get_task or get_tasks give full task data. For per-status counts (a census) call get_status_counts instead: one call, no paging.

Args:
- project_root: absolute path of the project root.
- ids: task ids to filter to; unknown ids are silently omitted. Omit for every task.
- tag: tag context (optional).
- page_size: return at most this many statuses (a positive int). Omitted means the whole map, with no pagination key.
- offset: zero-based index of the first status to return (default 0).
- auto_paginate: opt in to a one-page answer when the whole map is too large (default False).

Paging. A paged reply carries a pagination dict (total, offset, page_size, returned, has_more). Merge pages until pagination['has_more'] is False, advancing offset by the SERVED pagination['page_size'], not by the value you asked for. A reply with no pagination key is the complete map. Pages tile the population with no gaps and no duplicates.

Keep page_size at or under {STATUSES_SAFE_PAGE_SIZE}. A larger page can exceed the MCP response limit and fail at the transport with no reply from the server, which does not clamp it.

auto_paginate=True, with ids and page_size omitted, answers a population too large for one safe page with ONE page whose pagination carries auto_paginated: True. Keep paging until has_more is False: that first page is not the whole map. Without auto_paginate the complete map is returned.

get_external_statuses returns a FLAT {{dep: status}} dict, not this wrapped shape.
"""
