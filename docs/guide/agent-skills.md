
# Agent skills

rightsizer ships an [agent skill](https://agentskills.io) — the `SKILL.md`
format shared by Claude Code, Codex, pi, OpenCode and the
[skills.sh](https://skills.sh) CLI — so coding agents know how to right-size
workloads with this repo: the CLI and SDK, every platform, the safety
contract, and the served models.

The canonical copy lives in the repo at
[`skills/rightsizer/`](https://github.com/unionai-oss/rightsizer/tree/main/skills/rightsizer):

```
skills/
  README.md            installer docs
  install.sh           installer for the major harnesses
  rightsizer/
    SKILL.md           loaded when a task matches its description
    references/        cli.md, python-sdk.md, platforms.md, model-serving.md, safety.md
```

## Install

With the skills.sh CLI (works with every harness it supports):

```bash
npx skills add unionai-oss/rightsizer
```

Or with the bundled installer — it copies the skill into every harness
skills directory that exists on the machine:

```bash
git clone https://github.com/unionai-oss/rightsizer && cd rightsizer
./skills/install.sh            # ~/.claude/skills, ~/.codex/skills, ~/.agents/skills,
                               # ~/.pi/agent/skills, ~/.config/opencode/skills, ...
./skills/install.sh --list     # preview
./skills/install.sh --project  # also .claude/skills in the repo
./skills/install.sh --all      # also create harness dirs that do not exist yet
./skills/install.sh --dir DIR  # install somewhere custom
```

Or manually: copy `skills/rightsizer/` into your harness's skills directory
(e.g. `~/.claude/skills/rightsizer/`).

Re-run the installer after pulling; installs are replaced, never merged.

## What the agent learns

- deciding a workload across Kubernetes, Slurm, Flyte v2, Ray, Vertex AI, Azure
  ML, Databricks, AWS (SageMaker & Batch), Modal, SkyPilot, dstack, Metaflow,
  Airflow, or Python (`recommend`, `explain`, `apply`, `audit`, `outcome`)
- the S1–S5 safety contract: why reductions are *held* without evidence, and
  what never to do around it
- the estimator chain: converted quantile trees, served RightSize Bench
  decision models, pools and gates
- history stores and importers, and the `budget_ms` gotcha for CPU-served
  models