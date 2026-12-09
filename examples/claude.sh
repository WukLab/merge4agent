#!/bin/sh
set -eu
exec tmerge run --harness claude-code --image localhost/tmerge-shell \
  --output tmerge-claude-output \
  --prompt "Add a greeting to greeting.txt." \
  --prompt "Read greeting.txt and write a short summary to summary.txt." \
  "$@"
