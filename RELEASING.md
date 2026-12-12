# Releasing rightsizer

One tag (`vX.Y.Z`) publishes every channel from `.github/workflows/release.yml`:

| Channel | Name | What it is | Users run |
|---|---|---|---|
| PyPI | `rightsizer` | Python API + PyO3 core (`rightsizer._core`), abi3 wheels for CPython 3.10+ on Linux x86_64/aarch64 (manylinux2014) and macOS arm64/x86_64, plus an sdist | `uv add rightsizer`, `uvx rightsizer`, `pip install rightsizer` |
| PyPI | `rightsizer-runtime` | pure-Python runtime (`rightsizer` pins it exactly) | pulled in by `rightsizer` |
| PyPI | `rightsizer-cli` | the `rsz` binary as a platform wheel (maturin `bindings = "bin"`, like ruff) | `uv tool install rightsizer-cli`, `uvx --from rightsizer-cli rsz`, `pip install 'rightsizer[cli]'` |
| crates.io | `rightsizer-core`, `-features`, `-estimators`, `-history`, `-engine`, `-plugin`, `-k8s`, `-slurm`, `-cli` | the Rust crates, published in dependency order | `cargo install rightsizer-cli --locked`, `cargo add rightsizer-engine` |
| GitHub release | `rsz-X.Y.Z-<target>.tar.gz` ×4, `.deb` ×2, `.rpm` ×2, all wheels/sdists, `SHA256SUMS` | prebuilt `rsz` for Linux (glibc 2.17+) and macOS | `sudo apt install ./rightsizer_X.Y.Z_amd64.deb`, `sudo dnf install ./rightsizer-X.Y.Z-1.x86_64.rpm` |
| ghcr.io | `ghcr.io/unionai-oss/rsz:X.Y.Z` (+ `X.Y`, `latest` for stable) | linux/amd64 + linux/arm64 image the Helm chart deploys (`appVersion`) | `helm install …` |
| Homebrew | `unionai-oss/homebrew-tap` → `Formula/rightsizer.rb` | prebuilt `rsz`, macOS + Linux; stable releases only | `brew install unionai-oss/tap/rightsizer` |

`rsz` is compiled once per platform, in the `rightsizer-cli` wheel build
(manylinux2014 container on Linux). The tarballs, `.deb`/`.rpm`, container image
and Homebrew formula all carry that same binary.

Not published: `rightsizer-py` (the PyO3 crate, which ships only inside the
`rightsizer` wheel) and `xtask`. Both are `publish = false`.

## Versions

The version lives in one place: `[workspace.package].version` in `Cargo.toml`.
`scripts/set_version.py` keeps every other copy in step:

- `[workspace.dependencies]`: each workspace crate pinned `=X.Y.Z`, so crates.io
  releases always resolve to each other;
- `rightsizer` and `rightsizer-cli` on PyPI: `dynamic = ["version"]`, which maturin
  reads from the crates;
- `rightsizer`'s pins on `rightsizer-runtime==` and `rightsizer-cli==`, the static
  `rightsizer-runtime` version, and both `__version__` strings (the Flyte
  integration pins `rightsizer==__version__` into task images);
- the Helm chart's `version` and `appVersion` (the image tag it deploys).

Pre-releases use Cargo spelling, `0.2.0-rc.1`. The Python copies become
`0.2.0rc1`. A pre-release tag publishes to PyPI, crates.io, GitHub (marked
pre-release) and ghcr (`:0.2.0-rc.1` only, no `latest`). It skips Homebrew.

```bash
python scripts/set_version.py --print          # 0.1.0
python scripts/set_version.py 0.2.0            # bump everything, refresh Cargo.lock
python scripts/set_version.py --check v0.2.0   # what the release workflow runs
```

## First-time setup

Done once per repository. Steps marked **(org admin)** need unionai-oss
owner rights.

**GitHub (repository settings)**

- [ ] Actions allowed to use `PyO3/maturin-action`, `pypa/gh-action-pypi-publish`,
      `astral-sh/setup-uv`, `Swatinem/rust-cache`, `rust-lang/crates-io-auth-action`,
      `docker/*` (org Settings → Actions → General, if the org restricts actions).
- [ ] Environments (Settings → Environments). Each one can carry required reviewers
      and a `v*` tag rule if you want a human gate before publishing:
      - `pypi-rightsizer-runtime`, `pypi-rightsizer-cli`, `pypi-rightsizer`
        (one per PyPI project, because each trusted publisher needs its own);
      - `crates-io`, with secret `CARGO_REGISTRY_TOKEN` (below);
      - `homebrew`, with secret `HOMEBREW_TAP_TOKEN` (below).
- [ ] Tag protection (Settings → Rules → Rulesets): restrict creating `v*` tags
      to maintainers. A tag push is a publish.

**PyPI**: log in at <https://pypi.org/manage/account/publishing/> as the
unionai-oss PyPI account. Whoever registers the publisher becomes the project
owner. Add three **pending publishers**, because the projects don't exist until
the first upload:

| PyPI project | Owner | Repository | Workflow | Environment |
|---|---|---|---|---|
| `rightsizer-runtime` | `unionai-oss` | `rightsizer` | `release.yml` | `pypi-rightsizer-runtime` |
| `rightsizer-cli` | `unionai-oss` | `rightsizer` | `release.yml` | `pypi-rightsizer-cli` |
| `rightsizer` | `unionai-oss` | `rightsizer` | `release.yml` | `pypi-rightsizer` |

No PyPI token is stored anywhere. The publish jobs' `id-token: write` permission
is what authenticates them. (`rsz` is taken on PyPI and crates.io, so every
package is named `rightsizer*`; the executable is still `rsz`.)

**crates.io**: there are no pending publishers, so the first release needs a token.

- [ ] Log in at <https://crates.io> with a unionai-oss-controlled GitHub account and
      verify its email.
- [ ] Create an API token with scopes `publish-new` + `publish-update`, crate
      pattern `rightsizer*`. Save it as `CARGO_REGISTRY_TOKEN` in the `crates-io`
      environment.
- [ ] The first release creates **nine new crates**, and crates.io rate-limits new
      crates (a small burst, then about one every 10 minutes).
      `scripts/publish_crates.py` waits out the limit and retries, so the job can
      take an hour or more. To avoid the wait, email help@crates.io ahead of time
      and ask for a temporary new-crate limit increase for the account.
- [ ] After the first release, for each of the nine crates: add co-owners
      (`cargo owner --add github:unionai-oss:<team> <crate>`) and configure
      **trusted publishing** (crate Settings → Trusted Publishing: repository
      `unionai-oss/rightsizer`, workflow `release.yml`, environment `crates-io`).
      Then set the repository variable `CRATES_IO_TRUSTED_PUBLISHING=true` and
      delete the token.

**Homebrew tap** **(org admin)**

- [ ] Create the public repository `unionai-oss/homebrew-tap`. The `homebrew-`
      prefix is what makes `brew install unionai-oss/tap/<formula>` work. Add a
      README and an empty `Formula/` directory.
- [ ] Create a fine-grained personal access token, or better a GitHub App
      installation token, with **Contents: read and write** on
      `unionai-oss/homebrew-tap` only. Save it as `HOMEBREW_TAP_TOKEN` in the
      `homebrew` environment. Fine-grained PATs expire, so put the expiry date on
      the team calendar.

**ghcr.io**: nothing to set up before the first push; the workflow uses
`GITHUB_TOKEN`. After the first release:

- [ ] Make the package public (org → Packages → `rsz` → Package settings → Change
      visibility), and check that it is linked to the repository. The image's
      `org.opencontainers.image.source` label does the linking.

## Release checklist

1. [ ] **Pre-flight on a branch.**
       ```bash
       cargo update -p serde -p pin-project-lite   # if Cargo.lock still has yanked versions
       python scripts/set_version.py 0.2.0
       python scripts/set_version.py --check       # prints 0.2.0
       ```
       Commit the changed files (`Cargo.toml`, `Cargo.lock`, the pyprojects, both
       `__init__.py`, `Chart.yaml`), open a PR, and wait for `ci` and `packaging`
       to pass. `packaging` runs `cargo publish --workspace --dry-run`, builds the
       three PyPI packages, runs `twine check`, installs them with uv, and runs
       `rsz` / `rightsizer` / `uvx`.
2. [ ] **Optional rehearsal.** Run **release** manually from the branch (Actions →
       release → Run workflow) with `dry_run` checked, which is the default. It
       builds all 4 platforms, `.deb`/`.rpm`, the image (not pushed) and the
       formula, verifies everything, and publishes nothing. Download the
       `release-assets` artifact to try the binaries.
3. [ ] **Merge, tag, push.**
       ```bash
       git switch main && git pull
       git tag -a v0.2.0 -m "rightsizer 0.2.0" && git push origin v0.2.0
       ```
       The workflow refuses to run if the tag doesn't match the version.
4. [ ] **Approve** the environment deployments, if reviewers are required.
       Order: `pypi-rightsizer-runtime` → `pypi-rightsizer-cli` →
       `pypi-rightsizer`; `crates-io` runs in parallel; `homebrew` runs after the
       GitHub release.
5. [ ] **Check the results.**
       - <https://pypi.org/project/rightsizer/>: 4 wheels + sdist;
         <https://pypi.org/project/rightsizer-cli/>: 4 wheels + sdist;
         <https://pypi.org/project/rightsizer-runtime/>: 1 wheel + sdist
       - <https://crates.io/crates/rightsizer-cli> and the other 8 crates list the
         version; docs.rs builds (it can lag by an hour)
       - the GitHub release has 4 `rsz-*` tarballs, 2 `.deb`, 2 `.rpm`, the wheels,
         sdists and `SHA256SUMS`
       - `ghcr.io/unionai-oss/rsz:0.2.0` exists for amd64 and arm64
       - `unionai-oss/homebrew-tap` has a `rightsizer 0.2.0` commit, and the
         `brew install` smoke jobs passed
6. [ ] **Smoke-test from a clean machine.**
       ```bash
       uvx rightsizer@0.2.0 --version
       uvx --from rightsizer-cli@0.2.0 rsz --version
       uv run --with 'rightsizer==0.2.0' python -c "import rightsizer; print(rightsizer.__version__)"
       brew install unionai-oss/tap/rightsizer && rsz --version
       cargo install rightsizer-cli --version 0.2.0 --locked && rsz --version
       docker run --rm ghcr.io/unionai-oss/rsz:0.2.0 --version
       ```

## If something goes wrong

- **Re-running the tag is safe.** Re-run the failed jobs from the Actions page.
  The PyPI uploads use `skip-existing`, `scripts/publish_crates.py` skips crates
  already on crates.io, the GitHub release step uploads with `--clobber`, the
  image push overwrites the same tags, and the tap commit is a no-op if the
  formula didn't change.
- **crates.io stopped partway**, for example on the rate limit or a docs.rs-only
  failure: re-run the `crates.io` job. To publish by hand with the same token, run
  `python scripts/publish_crates.py`. It prints which crates it skips.
- **A broken release can't be overwritten.** No registry accepts the same version
  twice. Yank it (`cargo yank --version X.Y.Z <crate>` for each crate, or "Yank" on
  the PyPI release page), then fix forward with a patch release.
- **Tag/version mismatch:** delete the tag
  (`git push --delete origin vX.Y.Z && git tag -d vX.Y.Z`), run
  `scripts/set_version.py`, merge, and re-tag.
- **Homebrew is wrong or behind:** fix `scripts/homebrew_formula.py`, then
  re-render by hand from the release's checksums:
  `gh release download vX.Y.Z -p SHA256SUMS && python scripts/homebrew_formula.py X.Y.Z SHA256SUMS > Formula/rightsizer.rb`
  in a tap checkout. Commit and push.

## Not (yet) a channel

- **An apt/yum repository** (`apt install rightsizer` with no file path). Each
  release attaches `.deb`/`.rpm` files. A hosted repository would also need a
  GPG signing key (generated, stored as a secret, rotated) and repository
  metadata per release. Options when users ask for it: Cloudsmith or Packagecloud
  (free tiers for open source, which host and sign), or a self-hosted `aptly`
  repository published to GitHub Pages or a bucket.
- **homebrew-core** (`brew install rightsizer` with no tap). Formulae there must
  build from source and the project must meet Homebrew's notability bar. Revisit
  once the tap has users.
- **musllinux / Windows wheels.** Not built today. The `rightsizer` package
  declares Linux and macOS only.
