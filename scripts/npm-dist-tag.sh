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

if [[ ! "$latest" =~ ^([0-9]+\.[0-9]+)\.[0-9]+$ ]]; then
  echo "not a stable version under latest: ${latest:-<empty>}" >&2
  exit 1
fi
latest_line="${BASH_REMATCH[1]}"

if [[ ! "$version" =~ ^([0-9]+\.[0-9]+)\.[0-9]+ ]]; then
  echo "not a release version: ${version:-<empty>}" >&2
  exit 1
fi
line="${BASH_REMATCH[1]}"

if [[ "$version" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] && [ "$line" = "$latest_line" ] &&
  [ "$(printf '%s\n' "$latest" "$version" | sort -V | tail -n 1)" = "$version" ]; then
  echo latest
else
  echo "release-${line}"
fi
