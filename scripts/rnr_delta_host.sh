#!/usr/bin/env bash
# Run `rnr_pipeline.cli delta` (the daily RNR run) on a SHARED host, without docker compose and without a new docker network.
#
# Same pattern as drought-insurance/scripts/season_daily_host.sh: on the production host the docker address pools are used up,
# so compose cannot create its project network. This script uses `--network host` only and caps what the run may take from the
# other services on the host (--cpus, lowest --cpu-shares, --memory: a run that grows past RNR_MEM is killed alone).
#
#   bash scripts/rnr_delta_host.sh --year 2026 [--provinces "Ang Thong" Phuket] [--jobs 2] [--plan-only] [--apply]
#
# All arguments are passed to `delta` (see docs/RUNBOOK.md). Nothing is written to a database unless --apply is given AND the
# repo's .env sets RNR_DB_URL AND RNR_ALLOW_DB_WRITE=1 (a value set in the shell wins over .env). The result is the JSON list
# `delta` prints last (progress goes to stderr).
# Settings (environment): RNR_CPUS=8  RNR_MEM=32g  RNR_IMAGE=rnr-pipeline:dev
set -euo pipefail

REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO"

IMAGE="${RNR_IMAGE:-rnr-pipeline:dev}"
CPUS="${RNR_CPUS:-8}"
MEM="${RNR_MEM:-32g}"

ARGS=(--rm --network host --cpus "$CPUS" --memory "$MEM" --cpu-shares 256
      --user "$(id -u):$(id -g)" -e HOME=/tmp -e PYTHONPATH=/workspaces/rnr-pipeline/src
      -v "$REPO":/workspaces/rnr-pipeline -v /fs2:/fs2:ro -v /fs6:/fs6:ro -v /fs8:/fs8 -w /workspaces/rnr-pipeline)
# provenance for the run summary / manifest (the image has no git): what code, on which host
ARGS+=(-e "RNR_GIT_SHA=$(git -C "$REPO" rev-parse --short HEAD 2>/dev/null || true)" -e "RNR_HOST_NAME=$(hostname)")
[ -f .env ] && ARGS+=(--env-file .env)
[ -n "${RNR_ALLOW_DB_WRITE+x}" ] && ARGS+=(-e RNR_ALLOW_DB_WRITE)
[ -n "${COMMON_DB_API_BASE_URL+x}" ] && ARGS+=(-e COMMON_DB_API_BASE_URL)
exec docker run "${ARGS[@]}" "$IMAGE" delta "$@"
