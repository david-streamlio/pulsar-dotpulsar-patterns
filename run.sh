#!/usr/bin/env bash
# Convenience wrapper: ./run.sh 02   |   ./run.sh all   |   ./run.sh list
set -euo pipefail
cd "$(dirname "$0")"
exec dotnet run --project src/PulsarPatterns -- "${1:-list}"
