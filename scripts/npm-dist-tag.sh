#!/usr/bin/env bash
#
# Prints the npm dist-tag that version <version> of the @tonbo/sqlite-ursula
# packages is published under, given the version <latest> that `latest` names on
# npm now: `latest` for a stable release of the same <major>.<minor> line, at or
# above <latest>, and `release-<major>.<minor>` for any other version.
#
# So a release never moves `latest` to another line, up or down. A client of a
# newer line cannot open a database on an older server, and an install without
# a version takes `latest`. Moving it to another line is a separate step, the
# `latest` input of npm-publish.yml.

set -euo pipefail

version=${1:-}
latest=${2:-}

# Also refuses a <version> or <latest> that is none.
line=$("$(dirname -- "$0")/npm-latest-line.sh" "$version" "$latest")

if [[ "$version" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] && [ "$line" = same ] &&
  [ "$(printf '%s\n' "$latest" "$version" | sort -V | tail -n 1)" = "$version" ]; then
  echo latest
else
  IFS=. read -r major minor _ <<<"$version"
  echo "release-${major}.${minor}"
fi
