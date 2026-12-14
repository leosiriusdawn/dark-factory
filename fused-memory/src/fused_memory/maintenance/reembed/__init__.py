"""The re-embed engine: census, prepare, backup and apply every stored embedding under a new model, or restore it.

It implements plans/local-embedder-cutover-prd.md's engine leaves. ε's public seam is
``spec`` (the target embedder) plus ``derivation`` (the one text-derivation home).
A long live ``prepare`` runs in a transient ``systemd-run --user`` unit, never in an
agent shell.
"""
