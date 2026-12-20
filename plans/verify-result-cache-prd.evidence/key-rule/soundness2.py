"""Extra pattern counts for F2's literal rule, over the same covered files as
soundness.py. Usage: soundness2.py -> soundness2.json"""
import ast
import json
import sys
from collections import Counter
from pathlib import Path

FN = Path('<scratch>/fn')
sys.path.insert(0, str(FN))
import fn
from srcmodel import classify


def main():
    covered = set()
    for slug in fn.MODULES:
        tests, _ex, _e = fn.load_module(slug)
        for t in tests:
            covered |= {p for p in t['covered'] - t['pinned'] if p.endswith('.py')}
    c, files = Counter(), Counter()
    for p in sorted(covered):
        m = fn.rec_model(p)
        if m is None or not m.ok:
            continue
        tree = ast.parse(fn.GIT.blob(fn.TREE[p]))
        top = {x for s in tree.body for x in classify(s)[1]}
        local = Counter()
        for s in tree.body:
            kind, _ = classify(s)
            if kind == 'side':
                local['side_statements'] += 1
                loads = {n.id for n in ast.walk(s) if isinstance(n, ast.Name) and isinstance(n.ctx, ast.Load)}
                if loads & top:
                    local['side_statement_referring_to_a_top_level_name'] += 1
                if isinstance(s, (ast.Assign, ast.AugAssign, ast.AnnAssign)):
                    tg = s.targets if isinstance(s, ast.Assign) else [s.target]
                    if any(isinstance(x, (ast.Attribute, ast.Subscript)) for x in tg):
                        local['top_level_attribute_or_item_mutation'] += 1
                if isinstance(s, ast.Expr) and isinstance(s.value, ast.Call):
                    local['top_level_bare_call'] += 1
                if isinstance(s, (ast.If, ast.Try)):
                    local['top_level_if_or_try'] += 1
            if isinstance(s, ast.ClassDef):
                for b in s.body:
                    if isinstance(b, ast.AnnAssign) and isinstance(b.annotation, ast.Constant) and isinstance(b.annotation.value, str):
                        local['string_annotation_in_class_body'] += 1
        for x in ast.walk(tree):
            if isinstance(x, (ast.FunctionDef, ast.AsyncFunctionDef)):
                for a in (*x.args.args, *x.args.kwonlyargs):
                    if isinstance(a.annotation, ast.Constant) and isinstance(a.annotation.value, str):
                        local['string_annotation_on_parameter'] += 1
        c.update(local)
        for k, v in local.items():
            if v:
                files[k] += 1
    out = {'covered_files': len(covered), 'totals': dict(c), 'files_with': dict(files)}
    (FN / 'soundness2.json').write_text(json.dumps(out, indent=1))
    print(json.dumps(out, indent=1))


if __name__ == '__main__':
    main()
