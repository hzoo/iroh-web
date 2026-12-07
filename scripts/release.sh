#!/usr/bin/env bash
# Publishes dist/ as a commit on the `release` branch, tagged v<version>.
# Does nothing if that tag already exists, so it is safe to run on every push.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
REMOTE="${1:?usage: release.sh <git remote url>}"
VERSION="$(jq -r .version package.json)"

GIT_AUTH=()
if [[ -n "${GITHUB_TOKEN:-}" ]]; then
  AUTH_B64="$(printf 'x-access-token:%s' "$GITHUB_TOKEN" | base64 | tr -d '\n')"
  GIT_AUTH=(
    -c "http.https://github.com/.extraheader="
    -c "http.https://github.com/.extraheader=AUTHORIZATION: basic $AUTH_B64"
  )
fi

set +e
git "${GIT_AUTH[@]}" ls-remote --exit-code --tags "$REMOTE" "refs/tags/v$VERSION" >/dev/null
RC=$?
set -e
if [[ $RC -eq 0 ]]; then
  echo "v$VERSION is already released"
  exit 0
elif [[ $RC -ne 2 ]]; then
  echo "git ls-remote failed with exit code $RC" >&2
  exit "$RC"
fi

OUT="$(mktemp -d)"
trap 'rm -rf "$OUT"' EXIT
cp -R dist README.md LICENSE-MIT LICENSE-APACHE THIRD_PARTY_NOTICES "$OUT/"
jq 'del(.devDependencies, .scripts, .private)' package.json > "$OUT/package.json"
cd "$OUT"
git init -q -b release
git -c user.name="iroh-web release" -c user.email="release@users.noreply.github.com" \
  add -A
git -c user.name="iroh-web release" -c user.email="release@users.noreply.github.com" \
  commit -q -m "v$VERSION"
git tag "v$VERSION"
git "${GIT_AUTH[@]}" push --force "$REMOTE" release "v$VERSION"
echo "released v$VERSION"
