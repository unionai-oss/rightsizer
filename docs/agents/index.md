# Using rightsizer with agents

rightsizer is designed to be safe and legible for coding and operations agents.
Its read-only commands (`recommend`, `explain`, `audit`, `history show`) emit
structured JSON (`-o json`), every decision explains why an axis moved or was
held, and the [safety contract](../guide/safety.md) prevents silent OOMs even
when an agent acts on imperfect context.

## Quick start

Install the bundled [agent skill](skills.md) so your coding agent knows the
`rsz` CLI, the `rightsizer` Python SDK, every supported platform, and the S1–S5
safety contract:

```bash
npx skills add unionai-oss/rightsizer
```

Or install directly from a clone into every detected harness (Claude Code,
Codex, pi, OpenCode, and more):

```bash
git clone https://github.com/unionai-oss/rightsizer && cd rightsizer
./skills/install.sh
```

Once installed, ask your agent to right-size a manifest, explain a held
reduction, audit fleet waste, or wire a platform integration — the skill loads
automatically when a request matches.

## What's in this section

<div class="grid cards" markdown>

-   :lucide-sparkles:{ .lg .middle } __Agent skills__

    ---

    Install and update the `skills/rightsizer/` package across Claude Code,
    Codex, pi, OpenCode, and skills.sh, and see what reference docs it ships.

    [:octicons-arrow-right-24: Agent skills](skills.md)

-   :lucide-shield-check:{ .lg .middle } __Workflows & guardrails__

    ---

    Recommended read-only-first loops, `-o json` commands, S1–S5 guardrails an
    agent should never bypass, and ready-to-use prompt examples.

    [:octicons-arrow-right-24: Workflows & guardrails](workflows.md)

</div>

## How agents connect today

Agents invoke rightsizer through two supported interfaces:

- **`rsz` CLI** with `-o json` for manifest sizing, explanations, diffs,
  fleet audits, history inspection, and breaker/mode-ceiling checks.
- **`rightsizer` Python SDK** for programmatic `rs.recommend(...)` /
  `rs.decide_group(...)` calls (inspecting `d.held`, `d.advisories`, and
  `d.explanation`) and Python-native platforms.

!!! note "MCP server status"
    `rsz mcp` is specified in the design docs but **not implemented yet**.
    Use the `rsz` CLI (with `-o json`) or the Python SDK paired with the
    [agent skill](skills.md).
