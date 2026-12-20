"""The landing test probe: after a landing, run the pre-edit versions of the tests it edited.

For each recent landing, the probe checks out the landing's merged tree, puts
back the PRE-landing text of every test file the landing modified, runs only the
test functions whose bodies the landing changed, and records each one's outcome
(passed / failed / error / skipped, with the failure's first line). A row records
what happened and nothing more: whether an old test failing against new source
means the edit was a legitimate behaviour change or a weakened test is left to
whoever reads the store. The full description is docs/landing-test-probe.md.
Consumers import the submodules directly; this package re-exports nothing.
"""
