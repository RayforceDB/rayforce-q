#!/usr/bin/env bash
# Open the pull request that sets VERSION on dev: a branch off dev's head with
# the VERSION file bumped and the changelog's `## [Unreleased]` entries moved
# under `## [VERSION] - <today>`.
#
# dev only takes pull requests, so this commit goes through one like any
# other. Once it is merged, `make ship` opens the dev -> master pull request,
# and that one's merge starts .github/workflows/release.yml.
set -euo pipefail

version="${1:-}"
if ! grep -qE '^[0-9]+\.[0-9]+\.[0-9]+$' <<<"$version"; then
  echo "usage: make release VERSION=X.Y.Z" >&2
  exit 2
fi

cd "$(dirname "$0")/.."
die() { echo "$1" >&2; exit 1; }

[ -z "$(git status --porcelain --untracked-files=no)" ] || die "the working tree has changes; commit or stash them first"
git fetch --quiet origin dev
if git ls-remote --exit-code --tags origin "refs/tags/$version" >/dev/null; then
  die "tag $version already exists on origin"
fi
current="$(git show origin/dev:VERSION)"
[ "$current" != "$version" ] || die "dev is already at $version"

# What is released must be written down: stop if nothing sits under Unreleased.
entries="$(git show origin/dev:docs/CHANGELOG.md | awk '/^## \[Unreleased\]$/ { on = 1; next } /^## / { on = 0 } on && /^- /' | wc -l)"
[ "$entries" -gt 0 ] || die "docs/CHANGELOG.md has no entries under '## [Unreleased]'"

git switch --quiet -c "release/$version" origin/dev

echo "$version" > VERSION
# -i.bak, then remove: the one spelling of in-place sed that GNU and BSD share.
sed -i.bak "s/^## \[Unreleased\]\$/## [$version] - $(date -u +%Y-%m-%d)/" docs/CHANGELOG.md
rm docs/CHANGELOG.md.bak
notes="$(./scripts/changelog-section.sh "$version")"

git commit --quiet -am "release: $version"
git push --quiet -u origin "release/$version"
gh pr create --base dev --label skip-changelog --title "release: $version" --body "$notes

---
After the merge, \`make ship\` opens the \`dev\` -> \`master\` pull request; merging that one releases."
echo "Next: get the pull request merged, then run: make ship"
