#!/usr/bin/env bash
# Install the rightsizer agent skill into the agent harnesses on this machine.
#
#   ./skills/install.sh              user-level: every harness skills dir that exists
#   ./skills/install.sh --project    also .claude/skills and .pi/skills in this repo
#   ./skills/install.sh --list       show what would happen, change nothing
#   ./skills/install.sh --all        also create harness dirs that do not exist yet
#   ./skills/install.sh --dir DIR    install into DIR/rightsizer instead
#
# The canonical copy lives in this repo (skills/rightsizer/); the skills.sh CLI
# (`npx skills add unionai-oss/rightsizer`) is an alternative for every harness
# it supports. Re-run after pulling: installs are replaced, never merged.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SKILL="rightsizer"
SRC="$HERE/$SKILL"
MODE="user"; PROJECT=0; LIST=0; ALL=0; CUSTOM=""

while [[ $# -gt 0 ]]; do
  case "$1" in
    --project) PROJECT=1 ;;
    --list) LIST=1 ;;
    --all) ALL=1 ;;
    --dir) CUSTOM="${2:?--dir needs a path}"; shift ;;
    -h|--help) sed -n '2,12p' "$0"; exit 0 ;;
    *) echo "unknown argument: $1" >&2; exit 2 ;;
  esac
  shift
done

[[ -f "$SRC/SKILL.md" ]] || { echo "missing $SRC/SKILL.md" >&2; exit 1; }

HOME_DIR="${HOME}"
targets=()
if [[ -n "$CUSTOM" ]]; then
  targets+=("$CUSTOM/$SKILL")
else
  # (dir, label) — user-level; installed when the dir exists, or with --all
  candidates=(
    "$HOME_DIR/.claude/skills|Claude Code"
    "$HOME_DIR/.codex/skills|Codex"
    "$HOME_DIR/.agents/skills|shared agent skills (~/.agents)"
    "$HOME_DIR/.pi/agent/skills|pi"
    "$HOME_DIR/.config/opencode/skill|OpenCode"
    "$HOME_DIR/.config/opencode/skills|OpenCode (skills/)"
  )
  for c in "${candidates[@]}"; do
    d="${c%%|*}"
    if [[ -d "$d" || $ALL -eq 1 ]]; then
      targets+=("$d/$SKILL")
    elif ((LIST)); then
      echo "skip  $d (not present; --all to create)"
    fi
  done
  if ((PROJECT)); then
    ROOT="$(cd "$HERE/.." && pwd)"
    targets+=("$ROOT/.claude/skills/$SKILL")
    [[ -d "$ROOT/.pi" || $ALL -eq 1 ]] && targets+=("$ROOT/.pi/skills/$SKILL")
  fi
fi

if ((LIST)); then
  (( ${#targets[@]} )) || { echo "no targets (no harness skills dirs found; --all to create)"; exit 0; }
  printf 'would install %s ->\n' "$SRC"
  printf '  %s\n' "${targets[@]}"
  exit 0
fi

(( ${#targets[@]} )) || { echo "no targets (no harness skills dirs found; --all to create)"; exit 1; }
installed=0
for t in "${targets[@]}"; do
  mkdir -p "$(dirname "$t")"
  rm -rf "$t"
  cp -R "$SRC" "$t"
  echo "installed -> $t"
  installed=$((installed + 1))
done
echo "done: $installed install(s). Restart your harness (or start a new session) to pick the skill up."