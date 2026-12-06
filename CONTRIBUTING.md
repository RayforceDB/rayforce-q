# Contributing to rayforce-q

Thank you for helping. This page says how to build and test rayforce-q and what a pull
request needs before it merges, and how a release is made. Questions are welcome on the
[RayforceDB Zulip](https://rayforcedb.zulipchat.com); a vulnerability goes through
[SECURITY.md](SECURITY.md), not a public issue.

## Setup

You need a C toolchain (`make`, `clang`), `rsync`, `git` and Python 3 for the test
runner. rayforce-q is built against the RayforceDB core, which the Makefile clones:

```sh
git clone https://github.com/RayforceDB/rayforce-q && cd rayforce-q
make test                                         # clones and builds the core, runs the suite
RAYFORCE_LOCAL_PATH=/path/to/rayforce make test   # against your own checkout of the core
```

`RAYFORCE_REF` picks the core's branch, tag or commit; the comment at the top of the
Makefile lists the variables. To run the checks on every commit, enable the hook once:
`git config core.hooksPath .githooks`.

## Branches

Pull requests go to `dev`, the default branch. `master` holds releases only: the one
pull request it takes is `dev` → `master`, and merging it makes a release.

## Before you open a pull request

```sh
make lint          # clang-format the sources
make test          # the Rayfall suite, against a freshly built core
make recheck       # the suite again, without rebuilding the core
make rayforce && make check-binary   # when you touch what the embedded binary does
```

CI runs the suite on every pull request, and a pull request merges only when it passes.
[`test/README.md`](test/README.md) describes the suite.

## What a pull request needs

- **One purpose.** A fix or a feature, not several. Small pull requests are reviewed sooner.
- **A test** for a change in behaviour. A bug fix comes with the test that fails without it.
- **A changelog entry** under `## [Unreleased]` in [`docs/CHANGELOG.md`](docs/CHANGELOG.md),
  in the `Added`, `Changed` or `Fixed` group. Follow the entries already there: a bold
  first sentence that says what changed for the user, then what it was before and what it
  is now. Say plainly when a change breaks existing code or the wire behaviour. A pull
  request that changes nothing a user can see (CI, docs, repository upkeep) gets the
  `skip-changelog` label instead; ask a maintainer to add it.
- **Commit messages** in the style of the history: `type(scope): summary`, with the types
  `feat`, `fix`, `docs`, `test`, `build`, `ci`, `chore`. This is a convention, not a check.

## Review and merge

Every pull request needs an approval from a [code owner](.github/CODEOWNERS) and green CI.
Pull requests are squash-merged, so the pull request's title becomes the commit on
`dev`: write it as you would a commit message. Nobody pushes to `dev` or `master` directly.

## Releases

Maintainers release, with two pull requests:

```sh
make release VERSION=X.Y.Z   # opens "release: X.Y.Z" into dev
make ship                    # after it is merged: opens the dev -> master pull request "X.Y.Z"
```

`make release` writes the version to the `VERSION` file and turns the changelog's
`## [Unreleased]` heading into `## [X.Y.Z] - <date>`. The `dev` → `master` pull request is
checked for its title, the version and the changelog section, the binary is built on it,
and it is merged with a **merge commit**, never a squash: the merge commit's second parent
is `dev`'s head, so the next release shows only what is new.

The merge starts `.github/workflows/release.yml`, which builds the q-enabled binary,
creates the tag and the GitHub release from the changelog section, and announces it.
Nobody pushes a tag, and a tag is never moved.

## Conduct

Everyone taking part follows the [Code of Conduct](CODE_OF_CONDUCT.md).
