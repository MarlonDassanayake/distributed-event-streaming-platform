#!/usr/bin/env bash
# Emits a one-line description of the host machine for benchmark reports.
set -euo pipefail
if [[ "$(uname)" == "Darwin" ]]; then
  cpu=$(sysctl -n machdep.cpu.brand_string)
  cores=$(sysctl -n hw.ncpu)
  memgb=$(( $(sysctl -n hw.memsize) / 1073741824 ))
  echo "${cpu}, ${cores} cores, ${memgb} GB RAM, macOS $(sw_vers -productVersion) (Docker in a VM)"
else
  cpu=$(lscpu 2>/dev/null | awk -F: '/Model name/{gsub(/^ +/,"",$2); print $2; exit}')
  memgb=$(( $(awk '/MemTotal/{print $2}' /proc/meminfo) / 1048576 ))
  echo "${cpu:-unknown CPU}, $(nproc) cores, ${memgb} GB RAM, $(uname -sr)"
fi
