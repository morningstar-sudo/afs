#!/usr/bin/env bash
# Prepares Ubuntu 22.04 (WSL) for building and testing AFS. Safe to run again.
set -euo pipefail
cd "$(dirname "$0")/.."

sudo apt-get update -qq
sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -qq --no-install-recommends \
  build-essential clang libclang-dev pkg-config curl ca-certificates git python3-venv docker.io docker-buildx docker-compose-v2
sudo usermod -aG docker "$USER"
sudo systemctl enable --now docker

if ! [ -x "$HOME/.cargo/bin/rustup" ]; then
  curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs |
    sh -s -- -y --profile minimal --default-toolchain none
fi
# Installs the toolchain named in rust-toolchain.toml.
"$HOME/.cargo/bin/rustup" toolchain install

mkdir -p "$HOME/afs-build" "$HOME/afs-data"
[ -d "$HOME/afs-venv" ] || python3 -m venv "$HOME/afs-venv"
[ ! -f tests/e2e/requirements.txt ] || "$HOME/afs-venv/bin/pip" install -q -r tests/e2e/requirements.txt
