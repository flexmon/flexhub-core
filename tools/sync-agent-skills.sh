#!/usr/bin/env bash
#
# Bridge .agents/ -> .claude/ so Claude Code discovers this repo's skills.
#
# `.agents/` is the source of truth and is portable across agent tools.
# Claude Code only looks in `.claude/skills/` and `.claude/commands/`, so this
# script mirrors the former into the latter using **relative symlinks**, which
# git tracks natively. Commit the result and a `git pull` is all a teammate
# needs — Claude Code watches these directories and picks up adds, edits and
# removals within a running session.
#
# Layout produced, for the repo root and for every crate that has `.agents/`:
#
#     .claude/skills/<name>     -> ../../.agents/skills/<name>       (directory)
#     .claude/commands/<wf>.md  -> ../../.agents/workflows/<wf>.md   (file)
#
# Root-level skills load at session start. Per-crate skills load lazily, the
# first time Claude reads or edits a file in that crate, and are addressed as
# `crates/<crate>:<skill>` if the name collides with a root one.
#
# Idempotent. Prunes links whose target has gone away. Safe to re-run.
#
# Usage:  tools/sync-agent-skills.sh [--check]
#           --check   report drift and exit 1 instead of writing (for CI)

set -euo pipefail

REPO_ROOT="$(git -C "$(dirname "${BASH_SOURCE[0]}")" rev-parse --show-toplevel)"
cd "$REPO_ROOT"

CHECK_ONLY=0
[[ "${1:-}" == "--check" ]] && CHECK_ONLY=1

drift=0
created=0
pruned=0

note() { printf '%s\n' "$*"; }

# link <link_path> <target_relative_to_link_dir>
link() {
    local link_path="$1" target="$2"
    if [[ -L "$link_path" && "$(readlink "$link_path")" == "$target" ]]; then
        return 0
    fi
    drift=1
    if (( CHECK_ONLY )); then
        note "MISSING  $link_path -> $target"
        return 0
    fi
    mkdir -p "$(dirname "$link_path")"
    rm -rf "$link_path"
    ln -s "$target" "$link_path"
    note "link     $link_path -> $target"
    created=$((created + 1))
}

# Mirror one .agents directory into its sibling .claude directory.
sync_dir() {
    local base="$1"                       # dir containing .agents (may be ".")
    local prefix="${base%/}"; [[ "$prefix" == "." ]] && prefix=""
    [[ -n "$prefix" ]] && prefix="$prefix/"

    local skills_src="${prefix}.agents/skills"
    local cmds_src="${prefix}.agents/workflows"

    if [[ -d "$skills_src" ]]; then
        local d name
        for d in "$skills_src"/*/; do
            [[ -e "$d/SKILL.md" ]] || continue
            name="$(basename "$d")"
            link "${prefix}.claude/skills/${name}" "../../.agents/skills/${name}"
        done
    fi

    if [[ -d "$cmds_src" ]]; then
        local f name
        for f in "$cmds_src"/*.md; do
            [[ -e "$f" ]] || continue
            name="$(basename "$f")"
            link "${prefix}.claude/commands/${name}" "../../.agents/workflows/${name}"
        done
    fi
}

# Prune symlinks under .claude/{skills,commands} whose target no longer exists.
prune() {
    local l
    while IFS= read -r -d '' l; do
        [[ -e "$l" ]] && continue          # -e follows the link
        drift=1
        if (( CHECK_ONLY )); then
            note "DANGLING $l -> $(readlink "$l")"
        else
            note "prune    $l"
            rm -f "$l"
            pruned=$((pruned + 1))
        fi
    done < <(find . -path ./.git -prune -o \
                 \( -path '*/.claude/skills/*' -o -path '*/.claude/commands/*' \) \
                 -type l -print0)
}

# Every directory that owns a .agents/ — the repo root plus each crate.
while IFS= read -r -d '' agents_dir; do
    sync_dir "$(dirname "$agents_dir")"
done < <(find . -path ./.git -prune -o -name .agents -type d -print0)

prune

if (( CHECK_ONLY )); then
    if (( drift )); then
        note ""
        note "-> .claude/ is out of sync with .agents/. Run: tools/sync-agent-skills.sh"
        exit 1
    fi
    note "Agent skill bridge: in sync."
    exit 0
fi

note ""
note "Agent skill bridge: ${created} link(s) written, ${pruned} pruned."
note "Commit .claude/ so a git pull carries the skills to everyone."
