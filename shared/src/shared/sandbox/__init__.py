"""The OS sandbox mechanism agent launches are wrapped in: Landlock and bwrap.

Stdlib only. These modules probe for and build a confinement; whether an
unconfined launch is acceptable is policy, and each caller owns it
(plans/review-all-s19-package-layering-and-private-seams-prd.md D11). Nothing
is re-exported: import the module that defines the name.
"""
