"""Every task tool publishes one shared description for its project_root parameter.

Task tools identify the project by ``project_root`` alone and refuse a
``project_id`` (unknown_argument). That note reaches an agent through the
``project_root`` property of each tool's published inputSchema, written once
as ``fused_memory.server.agent_tool_descriptions.PROJECT_ROOT_PARAM_DESCRIPTION``
and delivered by the ``ProjectRoot`` alias in ``fused_memory.server.tools``.

The test walks the live tool surface, so a new tool that declares
``project_root: str`` instead of the alias fails it. It compares with the
constant, not a string literal, so rewording the note never fails it.
"""

from __future__ import annotations

from _fused_memory_tool_surface import FUSED_MEMORY_TOOL_PREFIX, registered_fused_memory_tools

from fused_memory.server.agent_tool_descriptions import PROJECT_ROOT_PARAM_DESCRIPTION


def test_every_project_root_tool_publishes_the_shared_description():
    project_root_tools = {
        name: tool.inputSchema['properties']['project_root']
        for name, tool in registered_fused_memory_tools().items()
        if 'project_root' in tool.inputSchema.get('properties', {})
    }

    assert f'{FUSED_MEMORY_TOOL_PREFIX}get_task' in project_root_tools, (
        'get_task declares no project_root, so this check would pass vacuously'
    )

    offenders = sorted(
        name
        for name, prop in project_root_tools.items()
        if prop.get('description') != PROJECT_ROOT_PARAM_DESCRIPTION
    )
    assert not offenders, (
        'these tools declare project_root without the shared ProjectRoot type '
        f'(fused_memory.server.tools::ProjectRoot): {offenders}'
    )


def test_no_project_root_tool_also_declares_project_id():
    """The shared description says "this tool declares no project_id"; keep that true."""
    both = sorted(
        name
        for name, tool in registered_fused_memory_tools().items()
        if {'project_root', 'project_id'} <= set(tool.inputSchema.get('properties', {}))
    )
    assert not both, (
        'these tools declare both project_root and project_id, so the shared ProjectRoot '
        f'description (PROJECT_ROOT_PARAM_DESCRIPTION) is false for them: {both}'
    )
