#!/bin/sh
# Reads a tracked file of the checkout.
set -eu
grep -q hello crates/core/data/greeting.txt
