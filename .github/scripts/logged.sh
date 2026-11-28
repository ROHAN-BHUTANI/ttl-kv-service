#!/usr/bin/env bash
# Usage: logged.sh NAME command [args...]
# Runs the command, writes everything it prints to NAME.log, appends a final
# "exit=N" line to the log, and exits with the command's own status.
set +e
set -o pipefail
name="$1"
shift
"$@" 2>&1 | tee "$name.log"
rc=${PIPESTATUS[0]}
echo "exit=$rc" | tee -a "$name.log"
exit "$rc"
