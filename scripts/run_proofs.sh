#!/usr/bin/env bash
# Runs the Nexus isolation, concurrency, canary, and time-travel proof suite
# and saves the full output (without API keys) to results/.
set -euo pipefail

mkdir -p results
STAMP="$(date -u +%Y%m%d_%H%M%S)"
COMMIT="$(git rev-parse --short HEAD)"
OUT="results/proof_${STAMP}_${COMMIT}.txt"

echo "Running proof suite for commit ${COMMIT}..."
echo "Output will be saved to ${OUT}"

go test -v -count=1 -timeout=5m -run TestProof ./internal/db ./internal/server | tee "${OUT}"
