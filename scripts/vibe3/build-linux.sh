#!/usr/bin/env bash
# Builds the Vibe3 AppImage from the last commit, in an Ubuntu 24.04 container.
# Usage: scripts/vibe3/build-linux.sh <build number> <empty output directory>
set -euo pipefail
cd "$(dirname "$0")/../.."
number=${1:?build number} out=$(realpath "${2:?output directory}")
[[ $number =~ ^[1-9][0-9]*$ ]] || { echo "The build number must be a whole number." >&2; exit 1; }
[[ -z $(ls -A "$out") ]] || { echo "$out is not empty." >&2; exit 1; }

node_version=$(jq -r .engines.node package.json)
version="$(jq -r .version apps/desktop/package.json)-vibe.$number"
git clone --quiet --depth 1 "file://$PWD" "$out/source"
podman build --quiet --build-arg "NODE_VERSION=$node_version" -t vibe3-build scripts/vibe3 >/dev/null

# The updater reads the feed baked in from T3CODE_DESKTOP_UPDATE_REPOSITORY.
podman run --rm --init --memory 9g --security-opt label=disable \
  -v "$out:/work" -v vibe3-pnpm-store:/store -v vibe3-electron:/root/.cache \
  -w /work/source -e CI=1 -e TMPDIR=/work/tmp \
  -e "T3CODE_DESKTOP_VERSION=$version" \
  -e T3CODE_DESKTOP_UPDATE_REPOSITORY=GijsRommers/vibe3 \
  vibe3-build bash -euo pipefail -c '
    mkdir -p /work/tmp
    npm install --global --silent "$(jq -r .packageManager package.json)"
    pnpm install --frozen-lockfile --store-dir /store \
      --filter=@t3tools/desktop... --filter=t3... --filter=@t3tools/scripts...
    cp .env.example .env
    node scripts/vibe3/brand.mjs
    PATH=$PWD/node_modules/.bin:$PATH vp run dist:desktop:linux
    mv release /work/release
  '
echo "Vibe3 $version is in $out/release"
