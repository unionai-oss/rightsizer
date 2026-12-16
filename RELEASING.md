# Releasing rightsizer

This is the runbook for publishing rightsizer to **PyPI**, **crates.io** and the
**Homebrew tap**. The same tag also publishes a GitHub release with `.deb`/`.rpm`
files and the `ghcr.io/unionai-oss/rsz` image. Everything runs from
`.github/workflows/release.yml`. People only do one-time setup, push a tag and
approve deployments.

- [Part 0: what gets published](#part-0-what-gets-published)
- [Part 1: one-time setup](#part-1-one-time-setup) (GitHub, PyPI, crates.io, Homebrew tap, ghcr)
- [Part 2: the first release](#part-2-the-first-release) (rehearse with `v0.1.0-rc.1`)
- [Part 3: every release](#part-3-every-release)
- [Part 4: verify a release](#part-4-verify-a-release)
- [Part 5: when something goes wrong](#part-5-when-something-goes-wrong)
- [Part 6: not (yet) a channel](#part-6-not-yet-a-channel)

UI labels below were current at the time of writing; registries rename buttons
now and then. If a label doesn't match, the field names still will.

---

## Part 0: what gets published

| Channel | Name | What it is | Users run |
|---|---|---|---|
| PyPI | `rightsizer-runtime` | pure-Python runtime. `rightsizer` pins it exactly | pulled in by `rightsizer` |
| PyPI | `rightsizer-cli` | the `rsz` binary as a platform wheel (maturin `bindings = "bin"`, like ruff) | `uv tool install rightsizer-cli`, `uvx --from rightsizer-cli rsz`, `uv add 'rightsizer[cli]'` |
| PyPI | `rightsizer` | Python API + PyO3 core. abi3 wheels (CPython 3.10+) for Linux x86_64/aarch64 (manylinux2014) and macOS arm64/x86_64, plus an sdist | `uv add rightsizer`, `uvx rightsizer`, `pip install rightsizer` |
| crates.io | `rightsizer-core`, `-features`, `-estimators`, `-history`, `-engine`, `-plugin`, `-k8s`, `-slurm`, `-cli` | the Rust crates, published in dependency order | `cargo install rightsizer-cli --locked` |
| Homebrew | `unionai-oss/homebrew-tap`, `Formula/rightsizer.rb` | prebuilt `rsz` for macOS and Linux. Stable releases only | `brew install unionai-oss/tap/rightsizer` |
| GitHub release | `rsz-X.Y.Z-<target>.tar.gz` ×4, `.deb` ×2, `.rpm` ×2, wheels, sdists, `SHA256SUMS` | prebuilt `rsz` | `sudo apt install ./rightsizer_X.Y.Z_amd64.deb` |
| ghcr.io | `ghcr.io/unionai-oss/rsz:X.Y.Z` (+ `X.Y` and `latest` for stable releases) | linux/amd64 + linux/arm64 image the Helm chart deploys | `helm install …` |

`rsz` is compiled once per platform, inside the `rightsizer-cli` wheel build.
The tarballs, `.deb`/`.rpm`, image and Homebrew formula all carry that same
binary. `rsz` is already taken on PyPI and crates.io, so every package is named
`rightsizer*`; the executable is still `rsz`. Not published: `rightsizer-py`
(the PyO3 crate, which ships only inside the `rightsizer` wheel) and `xtask`.
Both are `publish = false`.

### How the release workflow runs

```text
version ─┬─ wheels (2 packages × 4 platforms) ─┬─ linux-packages (.deb/.rpm)
         └─ sdists (+ rightsizer-runtime) ──────┴─ verify ─┬─ pypi-rightsizer-runtime → pypi-rightsizer-cli → pypi-rightsizer → github-release → homebrew → homebrew-smoke
                                                           ├─ crates-io
                                                           └─ container
```

- **Tag push (`v*`):** everything runs and publishes. The `pypi-*`, `crates-io`
  and `homebrew` jobs pause for approval if their environments require reviewers.
- **Manual run (Actions → release → Run workflow):** `dry_run` is checked by
  default. It builds and verifies everything, runs `crates.io plan (dry run)`,
  builds the image without pushing it and renders the formula. It publishes
  nothing.

### Versions

The version lives in one place, `[workspace.package].version` in `Cargo.toml`.
`scripts/set_version.py` writes every other copy:

- the `=X.Y.Z` pins in `[workspace.dependencies]`;
- `rightsizer`'s pins on `rightsizer-runtime==` and `rightsizer-cli==`;
- the static `rightsizer-runtime` version and both `__version__` strings;
- the Helm chart's `version` and `appVersion`.

`rightsizer` and `rightsizer-cli` get their version from maturin
(`dynamic = ["version"]`).

Pre-releases use Cargo spelling (`0.2.0-rc.1`); the Python copies become
`0.2.0rc1`. A pre-release tag publishes to PyPI and crates.io (where it is
never picked by default), marks the GitHub release as a pre-release, pushes only
the exact image tag, and **skips Homebrew**.

```bash
python scripts/set_version.py --print           # 0.1.0
python scripts/set_version.py 0.2.0             # bump every copy, refresh Cargo.lock
python scripts/set_version.py --check v0.2.0    # what the release workflow runs
```

---

## Part 1: one-time setup

Do this once, before the first tag. Each subsection ends with a check. Who can
do each part:

| Part | Needs |
|---|---|
| 1.1 GitHub | admin on `unionai-oss/rightsizer` |
| 1.2 PyPI | the unionai-oss PyPI account (2FA) |
| 1.3 crates.io | a GitHub account that will own the crates; org owner to approve crates.io's OAuth access to `unionai-oss` (for team owners) |
| 1.4 Homebrew tap | org owner (to create the repo, and to approve the fine-grained token if the org requires approval) |
| 1.5 ghcr | org owner (package visibility), after the first release |

### 1.1 GitHub: environments, secrets, tag protection

**a. Allowed actions.** Org Settings → Actions → General → Policies. If the org
allow-lists actions, allow these:

- `actions/*`, `astral-sh/setup-uv`, `PyO3/maturin-action`,
  `pypa/gh-action-pypi-publish`
- `Swatinem/rust-cache`, `rust-lang/crates-io-auth-action`
- `docker/setup-buildx-action`, `docker/login-action`, `docker/build-push-action`

**b. Environments.** Repo Settings → Environments → **New environment**. Create
these five. The names must match exactly, because the workflow and the PyPI
trusted publishers refer to them:

| Environment | Used by | Secrets |
|---|---|---|
| `pypi-rightsizer-runtime` | job `pypi-rightsizer-runtime` | none (OIDC) |
| `pypi-rightsizer-cli` | job `pypi-rightsizer-cli` | none (OIDC) |
| `pypi-rightsizer` | job `pypi-rightsizer` | none (OIDC) |
| `crates-io` | job `crates-io` | `CARGO_REGISTRY_TOKEN` (1.3) |
| `homebrew` | job `homebrew` | `HOMEBREW_TAP_TOKEN` (1.4) |

For each environment:

- **Deployment branches and tags** → *Selected branches and tags* → **Add
  deployment branch or tag rule** → **Ref type: *Tag*** → pattern `v*`. Publish
  jobs can then only run from release tags, so a manual run with `dry_run`
  unchecked from a branch fails at the environment gate. That's intended.

  > **The dialog defaults to *Branch*.** A `v*` *branch* rule looks the same in
  > the list, but it rejects every tag push, release candidates included, with
  > `Tag "v0.1.0-rc.1" is not allowed to deploy to <env> due to environment
  > protection rules`. To avoid the dropdown, run the script below. It is
  > idempotent and also replaces a `v*` rule that was added as a branch rule:

  ```bash
  REPO=unionai-oss/rightsizer
  for env in pypi-rightsizer-runtime pypi-rightsizer-cli pypi-rightsizer crates-io homebrew; do
    # drop any v* rule that was created as a *branch* rule
    for id in $(gh api "repos/$REPO/environments/$env/deployment-branch-policies" \
                  -q '.branch_policies[] | select(.name=="v*" and .type=="branch") | .id'); do
      gh api -X DELETE "repos/$REPO/environments/$env/deployment-branch-policies/$id"
    done
    # add the tag rule (a 303/"already exists" response means it's there)
    gh api -X POST "repos/$REPO/environments/$env/deployment-branch-policies" \
      -f name='v*' -f type=tag >/dev/null 2>&1 || true
  done
  ```

  The script assumes the environments already exist with *Selected branches and
  tags* chosen; it only changes their rules.
- Optional: **Required reviewers** → add the release maintainers, and leave
  *Prevent self-review* off unless two people will be around for every release.
  Each publish then waits for a click.

**c. Tag protection.** Settings → Rules → Rulesets → **New ruleset → New tag
ruleset**:

- Name: `release tags`, Enforcement: *Active*.
- Target tags → **Add target → Include by pattern** → `v*`.
- Rules: check **Restrict creations**, **Restrict updates** and **Restrict
  deletions**.
- Bypass list: add the maintainers (or a `release` team) with *Always allow*.

A pushed tag is a publish, and registries never accept the same version twice,
so only maintainers should be able to create or move `v*` tags.

**Check:** Settings → Environments lists five environments; `crates-io` and
`homebrew` each show one secret (after 1.3 and 1.4). Every environment must have
exactly one rule, `v* (tag)`; `type` must say `tag`, not `branch`:

```bash
for env in pypi-rightsizer-runtime pypi-rightsizer-cli pypi-rightsizer crates-io homebrew; do
  printf '%-26s ' "$env"
  gh api "repos/unionai-oss/rightsizer/environments/$env/deployment-branch-policies" \
    -q '[.branch_policies[] | "\(.name) (\(.type))"] | join(", ")'
done
# expected on every line: v* (tag)
```

### 1.2 PyPI: three trusted publishers

PyPI's *trusted publishing* lets the workflow upload with a short-lived OIDC
token, so no PyPI API token exists anywhere. The projects don't exist yet, so
you register **pending** publishers. The first successful upload creates the
project and turns the pending publisher into a normal one.

1. Log in at <https://pypi.org> as the **unionai-oss PyPI account**, not a
   personal account. Whoever registers a pending publisher becomes the owner of
   the project it creates. The account needs 2FA.
2. Check that the three names are still free (a 404 means free):
   ```bash
   for n in rightsizer rightsizer-runtime rightsizer-cli; do
     printf '%s: ' "$n"; curl -s -o /dev/null -w '%{http_code}\n' "https://pypi.org/pypi/$n/json"
   done
   ```
   A pending publisher does **not** reserve a name. If someone uploads a project
   with that name first, the pending publisher becomes useless. Don't leave a
   long gap between this step and the first release.
3. Go to <https://pypi.org/manage/account/publishing/> → *Add a new pending
   publisher* → **GitHub** tab. Submit the form three times, once per row:

   | PyPI Project Name | Owner | Repository name | Workflow name | Environment name |
   |---|---|---|---|---|
   | `rightsizer-runtime` | `unionai-oss` | `rightsizer` | `release.yml` | `pypi-rightsizer-runtime` |
   | `rightsizer-cli` | `unionai-oss` | `rightsizer` | `release.yml` | `pypi-rightsizer-cli` |
   | `rightsizer` | `unionai-oss` | `rightsizer` | `release.yml` | `pypi-rightsizer` |

   - *Workflow name* is the file name only (`release.yml`), not the path.
   - *Environment name* is optional on PyPI, but fill it in. It ties each project
     to one GitHub environment, so a compromised job can't upload another
     project, and PyPI won't accept two pending publishers whose fields are all
     identical.
4. After the first release:
   - If unionai-oss has a PyPI **organization**, move each project into it (project
     → *Settings* → *Transfer project to organization*).
   - Otherwise add a second maintainer to each project (*Collaborators* → *Invite*)
     so the projects never depend on one login.
   - Open each project's *Publishing* page and confirm the GitHub publisher is
     listed as active, not pending.

**Check:** <https://pypi.org/manage/account/publishing/> lists three pending
publishers, each with the right environment.

### 1.3 crates.io: token for the first release, then trusted publishing

crates.io has no pending publishers, so the first release, which creates the
crates, needs an API token. After that, switch to trusted publishing (OIDC) and
delete the token.

**a. Account.**

1. Sign in at <https://crates.io> with **GitHub**. Use the account that should
   own the crates; it can add co-owners later.
2. <https://crates.io/settings/profile> → add and **verify an email address**.
   crates.io refuses to publish from an account without a verified email.
3. Check that the names are free (a 404 means free):
   ```bash
   for c in core features estimators history engine plugin k8s slurm cli; do
     printf 'rightsizer-%s: ' "$c"
     curl -s -o /dev/null -w '%{http_code}\n' -A 'rightsizer-release-check' "https://crates.io/api/v1/crates/rightsizer-$c"
   done
   ```

**b. API token.** <https://crates.io/settings/tokens/new>:

| Field | Value |
|---|---|
| Name | `unionai-oss/rightsizer release (first publish)` |
| Expiration | 30 days. It only needs to survive until trusted publishing is on |
| Scopes | `publish-new`, `publish-update` (nothing else) |
| Crates | `rightsizer*` |

Copy the token; it is shown once. In GitHub: Settings → Environments →
`crates-io` → **Add environment secret** → name `CARGO_REGISTRY_TOKEN`, paste
the token. Don't put it in repository secrets, where any workflow could read it.

**c. The new-crate rate limit.** The first release creates **nine new crates**.
crates.io lets an account publish a small burst of new crates and then about
one more every ten minutes; updates to existing crates aren't limited this way.
`scripts/publish_crates.py` notices HTTP 429, waits 11 minutes and retries (up
to 8 times per crate), so the `crates-io` job can take an hour or more. The job
timeout is 180 minutes. Ways to make it faster:

- Rehearse with `v0.1.0-rc.1` (Part 2). The nine crates are created at the rc,
  and `v0.1.0` is then a plain update.
- Or email help@crates.io a few days ahead, name the account and the crates,
  and ask for a temporary higher new-crate limit.

**d. After the first release: co-owners.** A crate owned by one person is a bus
factor of one. For team ownership:

1. An org owner approves crates.io's OAuth app for `unionai-oss` (github.com →
   org Settings → Third-party access → OAuth app policy → crates.io →
   *Grant*). Alternatively the crate owner can request access during their next
   crates.io login.
2. Add the team (or named people) to every crate:
   ```bash
   cargo login   # with a personal token that has the change-owners scope
   for c in core features estimators history engine plugin k8s slurm cli; do
     cargo owner --add github:unionai-oss:<team-slug> "rightsizer-$c"
   done
   ```
   Team owners can publish and yank, but can't add or remove owners. Add at least
   one more named user too (`cargo owner --add <github-login> …`).

**e. After the first release: trusted publishing.**

1. For **each** of the nine crates: <https://crates.io/crates/rightsizer-core/settings>
   (change the crate name) → *Trusted Publishing* → *Add* → GitHub:

   | Field | Value |
   |---|---|
   | Repository owner | `unionai-oss` |
   | Repository name | `rightsizer` |
   | Workflow filename | `release.yml` |
   | Environment | `crates-io` |

2. In GitHub: Settings → Secrets and variables → Actions → **Variables** →
   **New repository variable** → `CRATES_IO_TRUSTED_PUBLISHING` = `true`. The
   `crates-io` job then gets its token from `rust-lang/crates-io-auth-action`
   instead of the secret.
3. Delete the `CARGO_REGISTRY_TOKEN` environment secret, then revoke the token
   at <https://crates.io/settings/tokens>.
4. If a crate's settings offer an option to accept **only** trusted publishing,
   turn it on after the next release has gone through trusted publishing.

**Check (before the first release):** the `crates-io` environment has
`CARGO_REGISTRY_TOKEN`; the variable `CRATES_IO_TRUSTED_PUBLISHING` is unset.

### 1.4 Homebrew tap

`brew install unionai-oss/tap/rightsizer` resolves to the repository
`github.com/unionai-oss/homebrew-tap`; Homebrew adds the `homebrew-` prefix
itself. The release workflow commits `Formula/rightsizer.rb` there, so it needs
a token that can push to that one repository.

**a. Create the tap repository (org owner).**

```bash
gh repo create unionai-oss/homebrew-tap --public \
  --description "Homebrew formulae for unionai-oss projects" --clone
cd homebrew-tap
mkdir Formula && touch Formula/.gitkeep
cat > README.md <<'EOF'
# unionai-oss Homebrew tap

    brew install unionai-oss/tap/rightsizer   # rsz

Formulae are generated by each project's release workflow. Don't edit them by hand.
EOF
git add . && git commit -m "Initialize tap" && git push -u origin main
```

- The repository must be **public**. Homebrew clones taps anonymously.
- If you protect `main` on the tap, allow the token's identity to push. The
  workflow pushes straight to the default branch and does not open PRs.

**b. Create the token.** Use one of these:

- *Fine-grained personal access token* (simplest). github.com → Settings →
  Developer settings → Personal access tokens → **Fine-grained tokens** →
  *Generate new token*:

  | Field | Value |
  |---|---|
  | Token name | `rightsizer release → homebrew-tap` |
  | Resource owner | `unionai-oss` |
  | Expiration | the longest the org allows. Put the date on the team calendar |
  | Repository access | *Only select repositories* → `unionai-oss/homebrew-tap` |
  | Repository permissions | **Contents: Read and write** (Metadata: read-only is added automatically) |

  If the org requires approval for fine-grained tokens, an org owner approves it
  under org Settings → Personal access tokens → Pending requests. The tap's
  commits are attributed to `github-actions[bot]`, but the push uses this token.
- *GitHub App* (no expiry, not tied to a person). Create an org-owned App with
  *Contents: Read and write*, install it on `homebrew-tap` only, and change the
  `homebrew` job to mint a token with `actions/create-github-app-token`. That
  needs a small workflow edit; the PAT works without one.

**c. Store it.** Repo Settings → Environments → `homebrew` → **Add environment
secret** → `HOMEBREW_TAP_TOKEN`.

**Check:** with the token in a shell variable,
`git ls-remote https://x-access-token:$TOKEN@github.com/unionai-oss/homebrew-tap.git`
lists `refs/heads/main`.

### 1.5 ghcr.io (after the first release)

The workflow pushes `ghcr.io/unionai-oss/rsz` with `GITHUB_TOKEN`; there's
nothing to set up beforehand. A new org package starts **private**, and the Helm
chart's users need to pull it anonymously, so after the first push:

- github.com/orgs/unionai-oss/packages → `rsz` → *Package settings* → *Change
  visibility* → **Public**.
- On the same page, confirm the package is linked to `unionai-oss/rightsizer`.
  The image's `org.opencontainers.image.source` label links it.
- Under *Manage Actions access*, check that `unionai-oss/rightsizer` has *Write*
  access, so later releases can push.

---

## Part 2: the first release

Rehearse the whole pipeline with a pre-release before cutting `v0.1.0`. A
pre-release creates the nine crates and the three PyPI projects for real, but
`pip`, `uv` and `cargo` never pick it by default. Homebrew and the `latest`
image tag are skipped. If something is wrong, you fix it on a pre-release
nobody installs.

1. **Dry run from `main`.** Actions → **release** → *Run workflow* → branch
   `main`, leave `dry_run` checked. This is the first time the four-platform
   matrix, nfpm and the image build run on GitHub. Fix anything red before going
   on. Download the `release-assets` artifact and try a binary for your machine.
2. **`v0.1.0-rc.1`.** Run the 1.1b check first: every environment must show
   `v* (tag)`. Then follow Part 3 with version `0.1.0-rc.1`.
   - The `crates-io` job will probably hit the new-crate rate limit and wait
     (1.3c). Let it run.
   - Afterwards, check the results (Part 4) with the pre-release commands.
3. **Post-first-release setup:**
   - PyPI: org transfer or collaborators (1.2 step 4).
   - crates.io: co-owners and trusted publishing (1.3d, 1.3e).
   - ghcr: make the package public (1.5).
4. **`v0.1.0`.** Follow Part 3 again with `0.1.0`. This time Homebrew publishes,
   and the `homebrew-smoke` jobs install from the tap on macOS and Linux.

---

## Part 3: every release

### 3.1 Prepare (on a branch)

```bash
git switch main && git pull
git switch -c release/v0.2.0

# 1. Dependencies: no yanked versions in Cargo.lock (cargo publish warns, users see it)
cargo package --workspace --no-verify --locked --allow-dirty 2>&1 | grep 'is yanked' | sort -u || echo 'no yanked deps'
cargo update -p serde -p pin-project-lite        # or whatever the line above reported

# 2. Bump every version copy, refresh Cargo.lock
python scripts/set_version.py 0.2.0
python scripts/set_version.py --check            # prints 0.2.0

# 3. Local pre-flight (optional; CI runs the same in the `packaging` workflow)
cargo publish --workspace --dry-run --locked --allow-dirty

git commit -am "release: v0.2.0"
git push -u origin release/v0.2.0
gh pr create --title "release: v0.2.0" --body "Version bump for v0.2.0."
```

`set_version.py` changes these files: `Cargo.toml`, `Cargo.lock`,
`python/rightsizer/pyproject.toml`, `python/rightsizer-runtime/pyproject.toml`,
both `__init__.py` files and `deploy/helm/rightsizer/Chart.yaml`.

Wait for **ci** and **packaging** to pass on the PR. `packaging` runs
`cargo publish --workspace --dry-run`, builds the three PyPI packages, runs
`twine check`, installs them with uv and runs `rsz`, `rightsizer` and `uvx`.

### 3.2 Optional: dry run of the release workflow

Actions → **release** → *Run workflow* → branch `release/v0.2.0`, `dry_run`
checked. Use it when the release touches packaging, the toolchain or the
dependency set.

### 3.3 Merge, tag, push

```bash
gh pr merge --squash --delete-branch     # or merge in the UI
git switch main && git pull
python scripts/set_version.py --check v0.2.0   # must print 0.2.0
git tag -a v0.2.0 -m "rightsizer 0.2.0"
git push origin v0.2.0
```

Tag the merge commit on `main`, not the release branch. The `version` job fails
the run if the tag and `Cargo.toml` disagree.

### 3.4 Watch and approve

```bash
gh run watch "$(gh run list --workflow release.yml --limit 1 --json databaseId -q '.[0].databaseId')"
```

Or open Actions → release → the run for the tag. When `verify` passes, the
publish jobs start. If environments require reviewers, *Review deployments*
appears. Approve in this order:

1. `pypi-rightsizer-runtime`
2. `pypi-rightsizer-cli`
3. `pypi-rightsizer`
4. `crates-io` (in parallel with the PyPI jobs)
5. `homebrew` (after the GitHub release; stable releases only)

`container` needs no approval.

### 3.5 Announce

After Part 4 passes:

- edit the GitHub release notes (they are auto-generated from PR titles);
- post in the team channel.

---

## Part 4: verify a release

Replace `0.2.0` with the version. For a pre-release, use the PEP 440 spelling
(`0.2.0rc1`) for PyPI and the Cargo spelling (`0.2.0-rc.1`) everywhere else.

**PyPI.** Expect 4 wheels + sdist for `rightsizer` and `rightsizer-cli`, and
1 wheel + sdist for `rightsizer-runtime`:

```bash
for p in rightsizer rightsizer-cli rightsizer-runtime; do
  echo "== $p"; curl -s "https://pypi.org/pypi/$p/0.2.0/json" | jq -r '.urls[].filename'
done
uvx rightsizer@0.2.0 --version                       # rightsizer 0.2.0 (native 0.2.0)
uvx --from rightsizer-cli@0.2.0 rsz --version        # rsz 0.2.0
uv run --no-project --with 'rightsizer==0.2.0' python -c "import rightsizer; print(rightsizer.__version__)"
# pre-release: add --prerelease allow to the uv/uvx commands
```

**crates.io.** All nine crates at the version. docs.rs can take up to an hour:

```bash
for c in core features estimators history engine plugin k8s slurm cli; do
  printf 'rightsizer-%s: ' "$c"
  curl -s -A 'rightsizer-release-check' "https://crates.io/api/v1/crates/rightsizer-$c/0.2.0" | jq -r '.version.num // "MISSING"'
done
cargo install rightsizer-cli --version 0.2.0 --locked --root "$(mktemp -d)" && echo ok
```

Then check that <https://docs.rs/crate/rightsizer-engine/0.2.0> shows a
successful build.

**Homebrew** (stable releases only). The `homebrew-smoke` jobs already ran
`brew install` and `brew test` on macOS and Linux. To double-check by hand:

```bash
brew update
brew info unionai-oss/tap/rightsizer       # shows 0.2.0
brew install unionai-oss/tap/rightsizer || brew upgrade unionai-oss/tap/rightsizer
rsz --version
brew test unionai-oss/tap/rightsizer
```

The tap's history should end in a `rightsizer 0.2.0` commit:
`gh api repos/unionai-oss/homebrew-tap/commits -q '.[0].commit.message'`.

**GitHub release and image.**

```bash
gh release view v0.2.0 --json assets -q '.assets[].name'   # 4 rsz-*.tar.gz, 2 .deb, 2 .rpm, wheels, sdists, SHA256SUMS
docker run --rm ghcr.io/unionai-oss/rsz:0.2.0 --version
docker buildx imagetools inspect ghcr.io/unionai-oss/rsz:0.2.0   # linux/amd64 + linux/arm64
```

---

## Part 5: when something goes wrong

**Re-running is safe.** Actions → the run → *Re-run failed jobs*. Every publish
step is idempotent:

| Step | On re-run |
|---|---|
| PyPI uploads | `skip-existing: true` skips files already uploaded and uploads the rest |
| `scripts/publish_crates.py` | skips any `name@version` already on crates.io |
| GitHub release | falls back to `gh release upload --clobber` |
| ghcr push | overwrites the same tags |
| tap commit | does nothing if the formula is unchanged |

| Symptom | Cause | Fix |
|---|---|---|
| `version` job: `tag 'v0.2.0' does not match version` | tagged before the bump merged, or tagged the wrong commit | `git push --delete origin v0.2.0 && git tag -d v0.2.0`, merge the bump, re-tag. Nothing was published |
| `pypi-*` / `crates-io` / `homebrew`: `Tag "v0.2.0" is not allowed to deploy to <env> due to environment protection rules` | the environment's `v*` rule was created as a **branch** rule, not a tag rule (1.1b). Nothing was published | run the 1.1b script (or delete the rule and re-add it as *Tag* `v*`), run the 1.1b check, then *Re-run failed jobs*. No re-tag is needed |
| PyPI: `invalid-publisher` / `Trusted publishing exchange failure` | pending publisher fields don't match: wrong workflow file name, environment name, or repo | fix the publisher on PyPI (1.2), then re-run the failed job |
| PyPI: `File already exists` | same file name uploaded before, even if since deleted | PyPI never accepts a file name twice. Bump to a patch version |
| PyPI: `rightsizer` fails to resolve `rightsizer-runtime==…` for users | `rightsizer` was uploaded before `rightsizer-runtime` | can't happen with the job order. If uploading by hand, upload runtime first |
| `crates-io` slow, log shows `crates.io rate limit … retry n/7` | new-crate rate limit (1.3c) | wait. If it times out, re-run the job; finished crates are skipped |
| `crates-io`: `failed to verify the token` / 403 | token expired, missing scope or pattern, or trusted publishing misconfigured | new token (1.3b), or fix the trusted-publishing entry for the failing crate (1.3e) |
| `crates-io`: `this crate exists but you don't seem to be an owner` | someone else owns that name | rename the crate in its `Cargo.toml` and in `[workspace.dependencies]`, or ask the owner to transfer it |
| `homebrew`: `Authentication failed` / 403 on push | `HOMEBREW_TAP_TOKEN` expired, or lacks Contents: write on the tap | new token (1.4b), re-run `homebrew` |
| `homebrew-smoke`: checksum mismatch | release asset re-uploaded after the formula was rendered | re-run `homebrew` (re-renders from `SHA256SUMS`), then `homebrew-smoke` |
| A job was skipped | its `needs` failed or was skipped (e.g. `homebrew` on a pre-release, publish jobs on a dry run) | expected; fix the upstream job and re-run |

**Publishing by hand** (last resort, from a clean checkout of the tag):

```bash
# crates.io: needs a token with publish-update
CARGO_REGISTRY_TOKEN=… python scripts/publish_crates.py

# Homebrew: re-render from the release's checksums, in a checkout of the tap
gh release download v0.2.0 -R unionai-oss/rightsizer -p SHA256SUMS
python <rightsizer>/scripts/homebrew_formula.py 0.2.0 SHA256SUMS > Formula/rightsizer.rb
git commit -am "rightsizer 0.2.0" && git push
```

PyPI by hand needs an API token, which this project deliberately doesn't have.
Re-run the workflow job instead.

**A broken release can't be replaced.** Yank it and ship a patch release:

- **PyPI:** project → *Manage* → *Releases* → the version → *Options* → *Yank*.
  Do this for all three projects. Installs that pin the exact version still work;
  nothing else picks it.
- **crates.io:**
  ```bash
  for c in core features estimators history engine plugin k8s slurm cli; do
    cargo yank --version 0.2.0 "rightsizer-$c"
  done
  ```
  `--undo` reverses it.
- **Homebrew:** revert the tap commit (`git revert HEAD && git push` in the tap),
  which puts users back on the previous version.
- **ghcr:** move `latest` back by re-tagging the previous version:
  `docker buildx imagetools create -t ghcr.io/unionai-oss/rsz:latest ghcr.io/unionai-oss/rsz:<previous>`.
- Then `python scripts/set_version.py 0.2.1` and run Part 3 again.

---

## Part 6: not (yet) a channel

- **A hosted apt/yum repository** (`apt install rightsizer` with no file path).
  Each release already attaches `.deb`/`.rpm` files, and `apt install ./file.deb`
  or `dnf install <url>` works today. A hosted repository also needs a GPG
  signing key (generated, kept secret, rotated) and repository metadata on every
  release. Options when users ask for it:
  - Cloudsmith or Packagecloud: free tiers for open source; they host and sign.
  - A self-hosted `aptly` repository published to GitHub Pages or a bucket.
- **homebrew-core** (`brew install rightsizer` with no tap). Formulae there must
  build from source and the project must meet Homebrew's notability bar.
  Revisit once the tap has users.
- **musllinux / Windows wheels.** Not built today. The `rightsizer` package
  declares Linux and macOS only.
- **TestPyPI.** Not used; the `-rc.N` pre-release rehearsal (Part 2) covers the
  same ground on the real registries without a second set of publishers.
