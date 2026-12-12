"""Extract landings, per-landing changes, import prints of changed .py blobs,
and the recording tree's file listing + .py sources (for static import
closure). Read-only git plumbing against $S/clone; batch processes only."""
import ast
import json
import subprocess
import sys
from pathlib import Path

from orchestrator.verify_cache.keys import import_print

S = Path('<scratch>')
REPO = S / 'clone'
END = '306f607ec7553f81d3565d1c18fab48750f4e22e'
OUT = S / 'sim'
SIM_SPAN_SECS = int(7 * 86400 + 9 * 3600)  # 7 days + 8h realistic warm-up + 1h slack


def git(*args, input_bytes=None):
    return subprocess.run(['git', '-C', str(REPO), *args], input=input_bytes, capture_output=True, check=True).stdout


def first_parent_landings():
    out = git('rev-list', '--first-parent', '-n', '900', '--format=%H %P %ct', END).decode()
    rows = []
    for line in out.splitlines():
        if line.startswith('commit '):
            continue
        parts = line.split()
        rows.append({'sha': parts[0], 'parent': parts[1], 'ct': int(parts[-1]), 'nparents': len(parts) - 2})
    end_ct = rows[0]['ct']
    return [r for r in rows if r['ct'] > end_ct - SIM_SPAN_SECS], end_ct


def diffs(landings):
    stdin = ''.join(f"{r['sha']} {r['parent']}\n" for r in landings).encode()
    raw = git('diff-tree', '--stdin', '-r', '--no-renames', '--raw', '-z', input_bytes=stdin).decode('utf-8', 'surrogateescape')
    tokens = raw.split('\0')
    changes, current, i = {}, None, 0
    while i < len(tokens):
        tok = tokens[i]
        if not tok:
            i += 1
            continue
        if tok.startswith(':'):
            oldmode, newmode, oldsha, newsha, status = tok[1:].split(' ')
            changes[current].append([oldmode, newmode, oldsha, newsha, status, tokens[i + 1]])
            i += 2
        else:
            current = tok.strip()
            changes.setdefault(current, [])
            i += 1
    return changes


def cat_blobs(shas):
    shas = sorted(set(shas))
    if not shas:
        return {}
    out = git('cat-file', '--batch', input_bytes=''.join(f'{s}\n' for s in shas).encode())
    blobs, pos = {}, 0
    for s in shas:
        nl = out.index(b'\n', pos)
        header = out[pos:nl].decode().split()
        size = int(header[2])
        blobs[s] = out[nl + 1:nl + 1 + size]
        pos = nl + 1 + size + 1
    return blobs


def main():
    landings, end_ct = first_parent_landings()
    changes = diffs(landings)
    for r in landings:
        r['changes'] = changes.get(r['sha'], [])
    zero = '0' * 40
    py_blobs = set()
    for r in landings:
        for oldmode, newmode, oldsha, newsha, _status, path in r['changes']:
            if path.endswith('.py'):
                for mode, sha in ((oldmode, oldsha), (newmode, newsha)):
                    if sha != zero and mode != '160000':
                        py_blobs.add(sha)
    blobs = cat_blobs(py_blobs)
    prints = {sha: import_print(src) for sha, src in blobs.items()}
    (OUT / 'landings.json').write_text(json.dumps({'end_ct': end_ct, 'end': END, 'landings': landings}))
    (OUT / 'prints.json').write_text(json.dumps(prints))
    # recording tree: every path (blobs + dirs) and .py sources
    listing = git('ls-tree', '-r', '-t', '-z', '--full-tree', END).decode('utf-8', 'surrogateescape')
    entries = {}
    for rec in filter(None, listing.split('\0')):
        meta, _tab, path = rec.partition('\t')
        mode, kind, oid = meta.split(' ')
        entries[path] = [mode, kind, oid]
    py = {p: e[2] for p, e in entries.items() if e[1] == 'blob' and p.endswith('.py')}
    srcs = cat_blobs(py.values())
    sources = {p: srcs[oid].decode('utf-8', 'replace') for p, oid in py.items()}
    (OUT / 'tree_entries.json').write_text(json.dumps(entries))
    (OUT / 'py_sources.json').write_text(json.dumps(sources))
    print(len(landings), 'landings in sim span;', len(prints), 'prints;', len(entries), 'tree entries;', len(sources), 'py files', file=sys.stderr)


if __name__ == '__main__':
    main()
