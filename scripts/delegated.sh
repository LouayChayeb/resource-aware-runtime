#!/bin/sh
# Runs a command inside a cgroup that systemd delegates to you, so the
# runtime can create per-job cgroups without root.
#
#   ./scripts/delegated.sh cargo test --test cgroups
#   ./scripts/delegated.sh ./target/release/cgroups
exec systemd-run --user --scope --quiet -p Delegate=yes "$@"
