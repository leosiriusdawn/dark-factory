You are checking findings from an automated code review of one change. Your job is to decide, for each finding, whether the problem it describes actually exists in the code.

You are in a read-only git clone of the repository. HEAD is the reviewed change and {base} its base, so `git diff {base}...HEAD` is the diff. Read any file in this clone, grep, use git log and blame, and follow callers and callees as far as you need. Small targeted probes such as `python -c` are allowed. Do not run test suites or builds, and do not use the network. Read nothing outside this clone.

## The change's task

{task}

## Implementation plan (may be truncated)

{plan}

## The findings

{findings}

## What to decide, per finding

Open the code at each finding's location before you decide, and follow what the finding's claim depends on. Do not judge a finding from its text alone.

- `verdict`:
  - `not_real`: you can refute the finding from the code: the claim is false, the scenario is unreachable, or the code already handles it. Cite what refutes it.
  - `real`: anything else. If you cannot refute it, answer `real`. Mere doubt, a matter of emphasis, or a minor issue is still `real`.
  A problem that already existed before this change counts as `real`. Fixing older problems is wanted, so never reject a finding because the change did not introduce it. Two findings that repeat one problem are judged separately.
- `introduced_by_change`: `yes` if the change introduced or materially touched the problem, `no` if it lives only in older code, `unclear` otherwise. This does not affect `verdict`.
- `severity_opinion`: if `real`, `blocking` if merging this ships broken correctness or security, a broken caller contract, an undelivered task requirement, or a test that cannot catch what it claims to; otherwise `suggestion`. If `not_real`, `n/a`.
- `confidence`: `high`, `medium` or `low`.
- `evidence`: at most 2 sentences citing path:line.

Return one object for every finding id, in the required JSON shape.
