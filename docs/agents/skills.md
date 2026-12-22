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

## Bundled reference docs

When a task matches, the agent reads `SKILL.md` first and pulls in focused
references as needed:

| file | covers |
|---|---|
| [`SKILL.md`](https://github.com/unionai-oss/rightsizer/blob/main/skills/rightsizer/SKILL.md) | Overview, trigger description, quick commands for every surface |
| [`references/cli.md`](https://github.com/unionai-oss/rightsizer/blob/main/skills/rightsizer/references/cli.md) | Every `rsz` command, config search order, and environment variables |
| [`references/python-sdk.md`](https://github.com/unionai-oss/rightsizer/blob/main/skills/rightsizer/references/python-sdk.md) | Typed Python API (`Context`, `recommend`, `outcome`, `decide_group`) |
| [`references/platforms.md`](https://github.com/unionai-oss/rightsizer/blob/main/skills/rightsizer/references/platforms.md) | Kubernetes, Slurm, Flyte v2, Ray, Vertex AI, Azure ML, Databricks, AWS, Modal, SkyPilot, dstack, Metaflow, Airflow, plugins, and the daemon |
| [`references/model-serving.md`](https://github.com/unionai-oss/rightsizer/blob/main/skills/rightsizer/references/model-serving.md) | Estimator Protocol backends, chains, pools, gates, and converted trees |
| [`references/safety.md`](https://github.com/unionai-oss/rightsizer/blob/main/skills/rightsizer/references/safety.md) | S1–S5 safety contract, trust levels, and mode semantics |

## When the skill triggers

The skill activates on resource-sizing requests across every supported surface:

- deciding a workload on Kubernetes, Slurm, Flyte v2, Ray, Vertex AI, Azure ML,
  Databricks, AWS (SageMaker AI & Batch), Modal, SkyPilot, dstack, Metaflow,
  Airflow, or Python (`recommend`, `explain`, `apply`, `audit`, `outcome`)
- investigating OOMs, wasted reservations, quotas, or why a reduction is *held*
- configuring history stores, importers, and the estimator chain (including
  converted quantile trees and served RightSize Bench decision models)
- respecting the S1–S5 safety contract and avoiding unsafe workarounds
