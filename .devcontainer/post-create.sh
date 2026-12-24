#!/usr/bin/env bash
set -euo pipefail

# kind is not packaged as a devcontainer feature, so install the pinned release.
KIND_VERSION=v0.33.0
ARCH=$(dpkg --print-architecture)
curl -fsSLo /tmp/kind "https://kind.sigs.k8s.io/dl/${KIND_VERSION}/kind-linux-${ARCH}"
sudo install -m 0755 /tmp/kind /usr/local/bin/kind

go mod download
