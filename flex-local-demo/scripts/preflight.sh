#!/usr/bin/env bash
# Ensure a usable container runtime is available BEFORE the demo runs.
#
# Policy: reuse whatever Docker daemon the user already has. It does not matter
# whether it comes from Docker Desktop, an already-running Colima, Rancher
# Desktop, OrbStack, Podman's docker shim, or a remote context — if `docker info`
# succeeds, we use it. We only suggest installing/starting something (with Colima
# as a lightweight last resort on macOS) when NO daemon is reachable at all.
set -euo pipefail

MIN_MEM_GB=4   # soft warning threshold for the demo

say()  { printf '%s\n' "$*"; }
ok()   { printf '\033[32m✓\033[0m %s\n' "$*"; }
warn() { printf '\033[33m•\033[0m %s\n' "$*"; }
err()  { printf '\033[31m✗\033[0m %s\n' "$*" >&2; }

# 1. Docker CLI present?
if ! command -v docker >/dev/null 2>&1; then
  err "'docker' CLI not found on PATH."
  case "$(uname -s)" in
    Darwin) say "  Install one of (either works):"
            say "    • Docker Desktop — https://docs.docker.com/desktop/"
            say "    • Colima (lightweight CLI) — brew install colima docker" ;;
    Linux)  say "  Install Docker Engine — https://docs.docker.com/engine/install/" ;;
    *)      say "  Install Docker for your platform — https://docs.docker.com/get-docker/" ;;
  esac
  exit 1
fi

# 2. Compose available? (prefer v2 `docker compose`, accept legacy v1)
if docker compose version >/dev/null 2>&1; then
  :
elif docker-compose version >/dev/null 2>&1; then
  warn "Using legacy docker-compose v1 (v2 'docker compose' recommended)."
else
  err "Docker Compose not found. Install Compose v2:"
  err "  mkdir -p ~/.docker/cli-plugins"
  err "  curl -SL https://github.com/docker/compose/releases/latest/download/docker-compose-linux-x86_64 \\"
  err "    -o ~/.docker/cli-plugins/docker-compose && chmod +x ~/.docker/cli-plugins/docker-compose"
  err "  (WSL2 users: also try enabling Docker Desktop WSL integration in Settings → Resources → WSL Integration)"
  exit 1
fi

# 3. Daemon reachable? -> reuse whatever it is.
if docker info >/dev/null 2>&1; then
  ctx="$(docker context show 2>/dev/null || echo default)"
  server="$(docker info --format '{{.ServerVersion}}' 2>/dev/null || echo '?')"
  ok "Docker daemon reachable (context: ${ctx}, server: ${server})."

  # Soft memory check — the demo wants ~2 GB at runtime, more to build.
  mem_bytes="$(docker info --format '{{.MemTotal}}' 2>/dev/null || echo 0)"
  if [ "${mem_bytes}" -gt 0 ] 2>/dev/null; then
    mem_gb=$(( mem_bytes / 1024 / 1024 / 1024 ))
    if [ "${mem_gb}" -lt "${MIN_MEM_GB}" ]; then
      warn "Docker has ~${mem_gb} GB RAM; the demo prefers ≥ ${MIN_MEM_GB} GB. Raise it in your Docker settings if you hit OOM."
    fi
  fi
  exit 0
fi

# 4. CLI present but daemon NOT reachable -> targeted, priority-ordered guidance.
err "Docker CLI found, but no daemon is reachable."
case "$(uname -s)" in
  Darwin)
    if [ -d "/Applications/Docker.app" ]; then
      say "→ Docker Desktop is installed but not running."
      say "  Start it, wait ~20 s for the whale icon to appear, then re-run:"
      say "    open -a Docker && sleep 20 && make demo"
    elif [ -d "/Applications/Rancher Desktop.app" ]; then
      say "→ Rancher Desktop is installed but the Docker daemon is not reachable."
      say "  1. Open Rancher Desktop:  open -a 'Rancher Desktop'"
      say "  2. Wait for the spinner to stop (can take 1–2 min on first launch)."
      say "  3. Go to Preferences → Container Engine → select 'dockerd (moby)', not containerd."
      say "  4. Re-run:  make demo"
      say "  If it is running and still failing, try:"
      say "    export DOCKER_HOST=unix://\$HOME/.rd/docker.sock && make demo"
    elif [ -d "/Applications/OrbStack.app" ]; then
      say "→ OrbStack is installed but not running."
      say "  Start it:  open -a OrbStack    # then wait ~10s"
      say "  Then re-run:  make demo"
    elif command -v colima >/dev/null 2>&1; then
      say "→ Colima is installed but not started. Run:"
      say "    colima start --cpu 4 --memory 8 && make demo"
    else
      say "→ No Docker runtime found. Install one of the following, then re-run 'make demo':"
      say ""
      say "    • OrbStack (recommended, fast, free for personal use)"
      say "        https://orbstack.dev  →  download → open → make demo"
      say ""
      say "    • Docker Desktop"
      say "        https://docs.docker.com/desktop/  →  install → open -a Docker → make demo"
      say ""
      say "    • Rancher Desktop (open-source)"
      say "        https://rancherdesktop.io  →  install → open → set engine to dockerd → make demo"
      say ""
      say "    • Colima (CLI, lightweight)"
      say "        brew install colima docker docker-compose"
      say "        colima start --cpu 4 --memory 8"
      say "        make demo"
    fi ;;
  Linux)
    say "→ Start the Docker service and re-run:"
    say "    sudo systemctl start docker    # or ensure rootless docker is running"
    say "  (add your user to the 'docker' group to run without sudo)" ;;
  *)
    say "→ Start your Docker daemon and re-run." ;;
esac
exit 1
