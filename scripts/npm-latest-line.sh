#!/usr/bin/env bash
#
# Prints where the <major>.<minor> line of release <version> stands to the line
# of the version <latest> that npm's `latest` names now: `older`, `same` or
# `newer`.
#
# An install without a version must not move people to a newer line, whose client
# cannot open a database on an older server. npm-dist-tag.sh keeps `latest` on
# its line by this, and pypi-publish.yml holds a newer line back, since pip has
# no tags and takes the highest version.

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

if [ "$line" = "$latest_line" ]; then
  echo same
elif [ "$(printf '%s\n' "$line" "$latest_line" | sort -V | tail -n 1)" = "$line" ]; then
  echo newer
else
  echo older
fi
