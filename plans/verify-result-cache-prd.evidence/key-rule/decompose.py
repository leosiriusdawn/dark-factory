"""Where F0 (D2n) invalidations come from: the test file or a conftest moved,
a recorded read moved, or only a covered source file moved; and of the last,
whether some executed function changed or only the import surface.
Usage: decompose.py -> decompose.json"""
import json
import sys
from collections import Counter
from pathlib import Path

FN = Path('<scratch>/fn')
sys.path.insert(0, str(FN))
import fn


def main():
    out = {}
    for slug in fn.MODULES:
        tests, _ex, _e = fn.load_module(slug)
        c = Counter()
        landing_files = Counter()
        for t in tests:
            cov = t['covered'] - t['pinned']
            for ch, mn in fn.CHANGES:
                pin = bool(t['pinned'] & ch.keys())
                rd = bool(t['reads'] & mn)
                cv = cov & ch.keys()
                if not (pin or rd or cv):
                    continue
                c['inv_F0'] += 1
                if pin:
                    c['by_pinned'] += 1
                elif rd:
                    c['by_reads_only_or_with_covered'] += 1
                else:
                    c['by_covered_only'] += 1
                    kinds = set()
                    for p in cv:
                        landing_files[p] += 1
                        x = ch[p]
                        m = fn.rec_model(p) if p.endswith('.py') else None
                        if not x.get('py') or m is None or not m.ok:
                            kinds.add('whole')
                        elif x['ip']:
                            kinds.add('ip')
                        else:
                            kinds.add('body_only')
                    c['covered_only_with_a_whole_content_file'] += 'whole' in kinds
                    c['covered_only_ip_moved_no_whole'] += 'ip' in kinds and 'whole' not in kinds
                    c['covered_only_body_only'] += kinds == {'body_only'}
        out[slug] = {'counts': dict(c), 'top_covered_only_files': landing_files.most_common(8)}
        print(slug, dict(c), file=sys.stderr, flush=True)
    (FN / 'decompose.json').write_text(json.dumps(out, indent=1))


if __name__ == '__main__':
    main()
