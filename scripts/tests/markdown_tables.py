"""Read rendered markdown tables back for assertions: each table's header cells and body rows.

A plain module rather than a conftest fixture: conftest puts this directory on
``sys.path``, so the test files import it by bare name.
"""
from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class MarkdownTable:
    header: list[str]
    body: list[list[str]]


def markdown_tables(text: str) -> list[MarkdownTable]:
    """Every run of consecutive lines starting with '|' in *text*, in order. Each cell is stripped, the first
    line is the header, the separator line after it is skipped and the rest is the body."""
    tables: list[MarkdownTable] = []
    block: list[list[str]] = []
    for line in [*text.splitlines(), '']:
        if line.startswith('|'):
            block.append([cell.strip() for cell in line.strip().strip('|').split('|')])
        elif block:
            tables.append(MarkdownTable(header=block[0], body=block[2:]))
            block = []
    return tables
