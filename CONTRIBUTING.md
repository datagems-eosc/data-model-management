# Contributing

How a change reaches `main`, and how a release reaches the clusters. Set up
the environment first, as the README describes under "Getting started".

## Making a change

1. Branch from an up-to-date `main`.
2. Before pushing, run the checks, the tests and the documentation build:

   ```
   make check
   make test
   make docs-test
   ```

   CI runs the same three on every pull request. `make docs-test` builds the
   documentation site in strict mode, so a broken link fails it; it builds
   the API reference from the app, so a change to the routes can fail it too.

3. Open a pull request against `main`. Every change reaches `main` through a
   pull request.

In the pull request description, say:

- which environment variables are added, renamed or removed, with their
  defaults, and whether the service starts without them. Update the tables in
  the README as well. The dev and prod deployments set every variable
  explicitly, so they have to change before they can run the release that
  needs it.
- what changes for clients of the API, if anything.

Change dependencies through uv (`uv add`, `uv remove`, `uv lock`), so that
`pyproject.toml` and `uv.lock` stay in step. Never edit `uv.lock` by hand.

## Changelog

`CHANGELOG.md` records what each release changes for the clients of the API
and for the deployments, in the [Keep a Changelog](https://keepachangelog.com/en/1.1.0/)
format. A pull request that changes something either of them sees adds its
entry in the same pull request:

- under `## [Unreleased]` at the top, in the subsection that fits, in this
  order: Added, Changed, Deprecated, Removed, Fixed, Security. Add the
  subsection if it is not there yet.
- one entry per change, saying what changes for the reader rather than how
  the code does it, ending with the pull request's number once it is open:

  ```
  ### Fixed

  - `user_id` in `GET /dataset/search` filters by the datasets the user owns (#91).
  ```

- every environment variable added, renamed or removed, with its default,
  and whether the service starts without it;
- for a change that breaks what worked before, what breaks and what to do.

Tests, refactoring, CI and the repository's own documentation get no entry.

`make release` turns the Unreleased section into the new version's, and
refuses to release while it is empty.

## Formatting-only commits and git blame

Some commits only reformat files, such as `c9c143c` ("chore: apply the
pre-commit hooks to every file"), which first ran the pre-commit hooks over
the whole repository. `git blame` would show them as the last change to
every line they touched, hiding who really wrote it. `.git-blame-ignore-revs`
lists those commits, so that blame skips them and shows the change before.

GitHub's blame view reads the file on its own. For `git blame` in your clone,
run this once:

```
git config blame.ignoreRevsFile .git-blame-ignore-revs
```

To add a formatting-only commit, put its full hash in the file, under a
comment line with its subject, in a commit of its own after it. Merge that
pull request with a merge commit, not squash or rebase: both create new
commits, and the listed hash would not be on `main`.

## Releasing

A release is made on `main`, after the pull requests it releases are merged,
each with its changelog entry. Versions follow semantic versioning,
`MAJOR.MINOR.PATCH`; the entries under Unreleased show which part to bump.

1. Make the release commit and its tag, with the new version number:

   ```
   make release VERSION=<X.Y.Z>
   ```

   It checks that you are on `main`, with no uncommitted changes and in step
   with `origin/main`, and that `CHANGELOG.md` has entries under Unreleased.
   Then it sets the version in `pyproject.toml` and `uv.lock`, moves the
   Unreleased entries into a section for the version, dated today, commits
   only those three files, and tags the commit `v<X.Y.Z>`.

2. Push the commit and the tag, as the command prints:

   ```
   git push origin main
   git push origin v<X.Y.Z>
   ```

3. The tag starts the image workflow. The image is published once the run for
   the tag finishes green:

   ```
   https://github.com/datagems-eosc/data-model-management/actions/workflows/docker-image.yml
   ```

4. The tag also starts the documentation workflow, which publishes the site
   under the version, and as `latest` when it is the newest release. If its
   run fails, start it again by hand from the Actions tab, giving the tag as
   the version. It builds the tag's own commit, so it works for tags from
   0.4.8 on; earlier ones cannot build their docs without a Grafeo token.

   ```
   https://github.com/datagems-eosc/data-model-management/actions/workflows/deploy-docs.yml
   ```

The workflow builds only from a tag that is `v` followed by the version in
`pyproject.toml`: it refuses a tag on a commit with a different version, and a
tag without the `v` starts no build at all. `make release` gets both right.
Never move or delete a pushed tag. If a release is wrong, fix it in the next
one.

The image name repeats the organisation: the workflow prefixes
`datagems-eosc/` to `${{ github.repository }}`, which already contains it, so
images are published as
`ghcr.io/datagems-eosc/datagems-eosc/data-model-management:vX.Y.Z`. The
deployments pull that name, so it is kept as it is. Changing it would make
the next release publish under a new name while the deployments stay on the
last image of the old one.

## The documentation site

The site under `docs/` is published at
<https://datagems-eosc.github.io/data-model-management/>, one version per
release, with `latest` pointing to the newest. Change it like code, on a
branch: `make docs` serves it locally, and CI builds it on every pull request.
Releasing publishes it (step 4 above).

### The `gh-pages` branch

GitHub Pages serves the `gh-pages` branch as it is. [mike](https://github.com/jimporter/mike)
writes it, from `.github/workflows/deploy-docs.yml`: each publish adds one
commit with the built site. It shares no files with `main`:

| Path | Content |
| - | - |
| `vX.Y.Z/` | The built site of one release |
| `latest/` | The built site of the newest release |
| `versions.json` | The versions and their aliases, which the site's version selector reads |
| `index.html` | Redirects to `latest/` |
| `.nojekyll` | Makes Pages serve the files as they are |
| `README.md` | Says what the branch is, for whoever opens it on GitHub |

- Never commit to `gh-pages` by hand, never branch from it, and never merge
  it into another branch or another branch into it. Whatever is on it is
  public on the site.
- To publish a release's docs again, start the documentation workflow by
  hand with the release's tag, as step 4 above says. Do not run `mike deploy`
  yourself: the workflow builds from the tag and decides whether `latest`
  moves.
- To withdraw a release's docs, which is the one change made by hand, from an
  up-to-date `main`:

  ```
  git fetch origin gh-pages:gh-pages
  uv run --group docs mike delete --push <vX.Y.Z> --config-file docs/mkdocs.yml
  ```

  Never delete the version `latest` points to.

## Deploying

A release reaches a cluster when its deployment repository pins the new image
tag: first `data-model-management-deployment-dev`, then, once dev runs it,
`data-model-management-deployment-prod`. Tell whoever maintains them about any
environment variable the release adds, renames or removes.
