#!/usr/bin/env bash
# Forbidden substrings are passed from outside; none are stored in this file.
set -euo pipefail
cd "$(dirname "$0")/.."
patterns=()
if [[ -n "${ZVUCAST_PRIVATE_PATTERNS:-}" ]]; then
  IFS=',' read -ra extra <<< "$ZVUCAST_PRIVATE_PATTERNS"
  patterns+=("${extra[@]}")
fi
if [[ -f scripts/private-patterns.local ]]; then
  while IFS= read -r line; do
    [[ -z "$line" || "$line" == \#* ]] && continue
    patterns+=("$line")
  done < scripts/private-patterns.local
fi
if [[ ${#patterns[@]} -eq 0 ]]; then
  echo "check-private: empty pattern list" >&2
  exit 1
fi
# Key headers are concatenated so this script does not contain the literal string.
patterns+=("BEGIN OPENSSH PRIVATE ""KEY" "BEGIN RSA PRIVATE ""KEY")
if git rev-parse --is-inside-work-tree >/dev/null 2>&1; then
  mapfile -d '' files < <(git ls-files -z)
else
  mapfile -d '' files < <(
    find . -type f \
      -not -path './.git/*' \
      -not -path './target/*' \
      -not -path './target-*/*' \
      -not -path './dist/*' \
      -not -path './.superpowers/*' \
      -not -path '*/node_modules/*' \
      -print0
  )
fi
fail=0
for p in "${patterns[@]}"; do
  [[ -z "$p" ]] && continue
  if grep -F -n -e "$p" "${files[@]}" >/dev/null; then
    echo "forbidden pattern found: $p" >&2
    grep -F -n -e "$p" "${files[@]}" >&2 || true
    fail=1
  fi
done
exit "$fail"
