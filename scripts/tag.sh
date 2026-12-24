#!/usr/bin/env bash
# scripts/tag.sh v0.84.0: releases this commit as that version, i.e. pushes main and the tag in
# one atomic push, after checking what cannot be taken back. The Go module proxy keeps a version
# forever, and the services of every project build on it. So it refuses unless
#   - the version is vMAJOR.MINOR.PATCH, newer than every release, and not on origin;
#   - the working tree is clean and HEAD contains origin/main (main only moves forward);
#   - CI passed on this very commit. `ci` runs on every branch: push the commit to one, then run
#     this; while the run is in progress it waits.
#
#   git push origin HEAD:refs/heads/next     # CI runs on the commit
#   scripts/tag.sh v0.84.0                   # waits for it, then pushes main and the tag
#   scripts/tag.sh v0.84.0 -m "v0.84.0: what the release brings"   # an annotated tag with that message
#   scripts/tag.sh v0.84.0 --dry-run         # says what it would push, pushes nothing
#
# Afterwards both service templates have to pin the version (CommonVersion and the literals of
# their post_update hooks): ../devkit-registry/CLAUDE.md.
#
# Needs git and python3, and gh or curl to ask GitHub for the checks of the commit.
set -euo pipefail

cd "$(dirname "$0")/.."
fail() { echo "tag: $*" >&2; exit 1; }
usage() { echo 'usage: scripts/tag.sh vMAJOR.MINOR.PATCH [-m "<message>"] [--dry-run]' >&2; exit 2; }
version="" dry="" message=""
while [ $# -gt 0 ]; do
  case "$1" in
    --dry-run) dry=1 ;;
    -m) shift; [ $# -gt 0 ] || usage; message=$1 ;;
    v*) [ -z "$version" ] || usage; version=$1 ;;
    *) usage ;;
  esac
  shift
done
[[ "$version" =~ ^v[0-9]+\.[0-9]+\.[0-9]+$ ]] || usage

[ -z "$(git status --porcelain)" ] || fail "the working tree has changes that are not committed:"$'\n'"$(git status --short)"
git fetch -q origin main || fail "cannot fetch origin/main"
head=$(git rev-parse HEAD)
git merge-base --is-ancestor origin/main HEAD || fail "HEAD does not contain origin/main: rebase onto it, main only moves forward"

# What is released is what origin says, not the tags of this clone. (grep reads a here-string and
# never `grep -q` on a pipe: with pipefail, a grep that leaves at the first match kills the
# writer, and "found" would read as "not found".)
remote_tags=$(git ls-remote --tags origin 'v*') || fail "cannot list the tags of origin"
if grep "refs/tags/$version\$" <<<"$remote_tags" >/dev/null; then
  fail "$version is on origin already; a version is never moved, release the next one"
fi
git rev-parse -q --verify "refs/tags/$version" >/dev/null &&
  fail "the tag $version exists in this clone and not on origin: delete it (git tag -d $version), this script makes the tag it pushes"
newest=$(python3 -c '
import re, sys
tags = [m.group(1) for m in re.finditer(r"refs/tags/(v\d+\.\d+\.\d+)$", sys.stdin.read(), re.M)]
key = lambda v: tuple(int(x) for x in v[1:].split("."))
want = sys.argv[1]
newest = max(tags, key=key) if tags else ""
print(newest if newest and key(want) <= key(newest) else "")' "$version" <<<"$remote_tags")
[ -z "$newest" ] || fail "$version is not newer than $newest, the newest release on origin"

# The checks GitHub ran on this commit: all of them, of every run.
slug=$(git remote get-url origin | sed -E 's#^(git@[^:]+:|ssh://[^/]+/|https?://[^/]+/)##; s#\.git$##')
checks() {
  local json
  if command -v gh >/dev/null 2>&1; then
    json=$(gh api "repos/$slug/commits/$head/check-runs?per_page=100") || return 1
  else
    json=$(curl -fsS -H "Accept: application/vnd.github+json" "https://api.github.com/repos/$slug/commits/$head/check-runs?per_page=100") || return 1
  fi
  printf '%s' "$json" | python3 -c '
import json, sys
runs = json.load(sys.stdin).get("check_runs", [])
red = sorted({"%s (%s)" % (r["name"], r["conclusion"]) for r in runs if r["status"] == "completed" and r["conclusion"] not in ("success", "skipped", "neutral")})
running = sorted({r["name"] for r in runs if r["status"] != "completed"})
if not runs: print("none")
elif red: print("red " + ", ".join(red))
elif running: print("running " + ", ".join(running))
else: print("green " + ", ".join(sorted({r["name"] for r in runs})))'
}
waited=0
poll=${TAG_POLL_SECONDS:-20} # the tests of this script poll faster
while :; do
  state=$(checks) || fail "cannot ask GitHub for the checks of ${head:0:7} ($slug)"
  case "$state" in
    green*) echo "tag: CI passed on ${head:0:7}: ${state#green }"; break ;;
    red*) fail "CI failed on ${head:0:7}: ${state#red }. Nothing was pushed; fix it in a new commit and push that to the branch" ;;
    none)
      # nothing yet: either the commit was never pushed, or GitHub has not started the run
      grep "^$head" <<<"$(git ls-remote origin)" >/dev/null ||
        fail "GitHub has no checks for ${head:0:7} and no branch of origin points at it: push it to a branch first (git push origin HEAD:refs/heads/next)"
      [ "$waited" -lt 180 ] || fail "GitHub started no check for ${head:0:7} in three minutes; look at the Actions page"
      state="running (not started yet)" ;;
  esac
  case "$state" in running*)
    [ "$waited" -lt 2400 ] || fail "CI is still running on ${head:0:7} after 40 minutes: ${state#running }"
    [ $((waited % 60)) -ne 0 ] || echo "tag: waiting for CI on ${head:0:7}: ${state#running }"
    sleep "$poll"; waited=$((waited + poll)) ;;
  esac
done

if [ -n "$dry" ]; then
  echo "tag: would run: git push --atomic origin HEAD:refs/heads/main refs/tags/$version"
  exit 0
fi
if [ -n "$message" ]; then git tag -a "$version" -m "$message" "$head"; else git tag "$version" "$head"; fi
if ! git push --atomic origin HEAD:refs/heads/main "refs/tags/$version"; then
  git tag -d "$version" >/dev/null
  fail "the push was refused and nothing was released; the tag made for it is gone again"
fi
echo "tag: $version is ${head:0:7} on origin. Next: both templates pin it (../devkit-registry/CLAUDE.md)"
