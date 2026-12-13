"""Role-prompt guidance: the CHERRY_PICK_HEAD and REVERT_HEAD a sandboxed git cannot delete.

The measured mechanism and rationale are in docs/shared-repo-git-maintenance.md,
section "Pseudo-refs a sandboxed git cannot delete". The between-session clear is
`orchestrator/src/orchestrator/stale_pick_markers.py::clear_stale_pick_markers`;
this unit covers the in-session window that clear cannot reach.

`orchestrator/src/orchestrator/agents/roles.py` splices
`SANDBOX_PICK_MARKER_GUIDANCE` into the sandboxed roles, right after their
scope-boundary block. `orchestrator/tests/test_roles_sandbox_git_guidance.py`
checks the splices, never the wording. It is a leaf module.
"""

SANDBOX_PICK_MARKER_GUIDANCE = """
## Pick markers a sandboxed git cannot delete

When the sandbox is active, git cannot take the shared
`.git/packed-refs.lock`, so it cannot delete a ref. A `git cherry-pick`, a
`git revert --continue` or a replaying `git rebase` then prints an error
that it is unable to create `.../packed-refs.lock` (Permission denied), yet
exits 0 with its commits landed; check `git log`, not the error line. It can leave
`CHERRY_PICK_HEAD` or `REVERT_HEAD` behind. `git status` then reports a
cherry-pick or revert in progress, your next `git commit` takes its author
and date from the picked commit, and `git merge` refuses. Once the
operation has exited 0 and `git diff --cached --quiet` also exits 0, the
marker is stale. Remove it with
`rm -f "$(git rev-parse --git-dir)/CHERRY_PICK_HEAD" "$(git rev-parse --git-dir)/REVERT_HEAD"`.
Never run `--abort`, `--quit` or `--skip` for it. The harness also clears a
stale marker between sessions.
"""
