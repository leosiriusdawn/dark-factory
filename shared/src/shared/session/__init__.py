"""The fleet session registry library: records, leases, decisions and liveness.

Stdlib plus stdlib-only shared leaves. A bare shell reaches these modules
through orchestrator/src/orchestrator/session_registry.py's shared/src
bootstrap; every other caller imports them as ``shared.session.<module>``
(plans/review-all-s19-package-layering-and-private-seams-prd.md θ1). Nothing
is re-exported: import the module that defines the name.
"""
