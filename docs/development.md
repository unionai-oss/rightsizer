# Development

rightsizer is pre-1.0 and built in the open: the whole design lives in the
repository, and every part of it — the Rust core, the `rsz` CLI, the Python SDK, the
Kubernetes webhook, the Slurm plugins and the served models — is open to contribution,
from people and from coding agents working on someone's behalf.

## Ways to help

- **Report a bug or ask for a feature:** [open an issue](https://github.com/unionai-oss/rightsizer/issues/new).
  For bugs, include the command you ran, its output, `rsz --version`, and your platform
  and cluster versions. A minimal manifest or `rightsizer.toml` that reproduces the
  problem helps most.
- **Improve the docs:** every page has an edit button that opens the source file on
  GitHub; small fixes can go straight to a pull request.
- **Write code:** fix a bug, add a test, or pick up an open issue. For anything larger
  than a small fix — a new command, a store format, a plugin method — open an issue
  first so the design can be agreed before you build it, and check
  [the design specs](https://github.com/unionai-oss/rightsizer/tree/main/docs/spec):
  they are the contract the implementation is measured against, and deviations are
  recorded in [IMPLEMENTATION-NOTES.md](https://github.com/unionai-oss/rightsizer/blob/main/docs/IMPLEMENTATION-NOTES.md).
- **Make sizing better:** train, evaluate or serve models. The
  [RightSize Bench](https://github.com/unionai-oss/rightsize-bench) repository holds the
  training, benches and datasets, and the
  [v1 collection on Hugging Face](https://huggingface.co/collections/unionai/rightsize-bench-v1)
  publishes the baseline models.
- **Point an agent at it:** the [agent skill](guide/agent-skills.md) teaches coding
  agents the CLI, the SDK, every platform and the safety contract.

## Set up a working copy

```bash
git clone https://github.com/unionai-oss/rightsizer
cd rightsizer
cargo build -p rightsizer-cli                                  # target/debug/rsz
python -m venv .venv && .venv/bin/pip install maturin -e python/rightsizer-runtime
cd python/rightsizer && ../../.venv/bin/maturin develop        # rightsizer + rightsizer._core
```

The Rust workspace builds the core, the engine and the `rsz` CLI; the Python package
wraps the same core through `_core`, so a Python-side change usually needs the
`maturin develop` step again.

## Test and lint

```bash
cargo test --workspace --exclude rightsizer-py --no-fail-fast
cargo clippy --workspace --exclude rightsizer-py --all-targets -- -D warnings
cd python/rightsizer && ../../.venv/bin/maturin develop && cd -
.venv/bin/python -m pytest -q python/rightsizer-runtime/tests
.venv/bin/python -m pytest -q python/rightsizer/tests
helm lint deploy/helm/rightsizer --set cluster=c
```

The integration suites (k3d, Slurm in Docker, Flyte devbox, the plugin conformance
runner) need Docker and are gated per environment:
[ARCHITECTURE §6](https://github.com/unionai-oss/rightsizer/blob/main/docs/ARCHITECTURE.md#6-testing-strategy)
lists how to run each one.

## Build the docs

The site is [Zensical](https://zensical.org): Markdown in `docs/`, configuration in
`zensical.toml`.

```bash
pip install "zensical==0.1.6"      # or run it without installing: uvx zensical
zensical serve                     # http://localhost:8000, with live reload
zensical build --clean             # static site in site/
```

Every push to `main` rebuilds and deploys the site to GitHub Pages
(`.github/workflows/docs.yml`). Run `zensical build --clean` locally before opening a
pull request that touches `docs/`, so a broken page fails review before it ships.

## Where things live

- [**Architecture**](https://github.com/unionai-oss/rightsizer/blob/main/docs/ARCHITECTURE.md)
  — the code layout and its boundaries: which crate owns what, and the contracts
  between them.
- [**Design specs**](https://github.com/unionai-oss/rightsizer/tree/main/docs/spec)
  — the full design: `SPEC.md` (data model, estimators, safety, milestones) and one
  spec per platform (Kubernetes, Slurm, Flyte, Ray, managed ML, AWS, Modal,
  launchers, orchestrators, plugins, models).
- [**Implementation notes**](https://github.com/unionai-oss/rightsizer/blob/main/docs/IMPLEMENTATION-NOTES.md)
  — decisions, deviations from the specs and open items, round by round.