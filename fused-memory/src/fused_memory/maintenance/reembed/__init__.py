"""The re-embed engine: re-derive every stored embedding's text and embed it under a new model.

It implements plans/local-embedder-cutover-prd.md's engine leaves. ε's public seam is
``spec`` (the target embedder) plus ``derivation`` (the one text-derivation home).
A long live ``prepare`` runs in a transient ``systemd-run --user`` unit, never in an
agent shell.
"""
