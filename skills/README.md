# rightsizer agent skills

`skills/rightsizer/` is an [agent skill](https://agentskills.io) (the
`SKILL.md` format shared by Claude Code, Codex, pi, OpenCode and the
[skills.sh](https://skills.sh) CLI): it teaches an agent how to right-size
workloads with the `rsz` CLI and the `rightsizer` Python SDK — decisions,
history, the safety contract, every supported platform, and the served
RightSize Bench models.

```
skills/
  README.md            this file
  install.sh           installer for the major harnesses
  rightsizer/
    SKILL.md           the skill (loaded when a task matches its description)
    references/        cli.md, python-sdk.md, platforms.md, model-serving.md, safety.md
```

## Install

**skills.sh CLI** (works with every harness it supports):

```bash
npx skills add unionai-oss/rightsizer
```

**install.sh** (copies into the harness directories that exist on this
machine; `--list` to preview, `--dir DIR` to install somewhere custom):

```bash
./skills/install.sh          # user-level: ~/.claude/skills, ~/.codex/skills,
                             # ~/.agents/skills, ~/.pi/agent/skills, ...
./skills/install.sh --project   # also .claude/skills + .pi/skills in this repo
```

**Manually**: copy `skills/rightsizer/` into your harness's skills directory
(e.g. `~/.claude/skills/rightsizer/`, `~/.pi/agent/skills/rightsizer/`).

## What the skill covers

- deciding a Kubernetes manifest / Slurm sbatch / Python context / Flyte task
  / Ray task (`recommend`, `explain`, `apply`, `outcome`)
- the S1–S5 safety contract: why reductions are *held* without evidence, and
  what an agent should never do around it
- the estimator chain: converted quantile trees (`gbt`), served RightSize Bench
  decision models (Estimator Protocol), pools and gates
- history stores and importers

## Update

Re-run the installer after pulling; the skill tracks the repo's CLI and SDK.