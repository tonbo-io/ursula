#!/usr/bin/env bash
#
# Prints the version npm's `latest` names for @tonbo/sqlite-ursula. Fails if npm
# does not answer within about a minute.

set -euo pipefail

curl -fsS --max-time 15 --retry 3 --retry-max-time 45 \
  https://registry.npmjs.org/-/package/@tonbo%2fsqlite-ursula/dist-tags | jq -er .latest
