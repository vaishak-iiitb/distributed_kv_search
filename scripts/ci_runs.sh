#!/bin/sh
# Prints the GitHub Actions `ci` workflow runs as Markdown table rows:
#   | run | commit | branch | result | per-job results |
# Usage: scripts/ci_runs.sh [limit=20]   (needs the gh CLI, logged in)
set -u
gh run list --workflow ci --limit "${1:-20}" --json databaseId,headSha,headBranch,conclusion,status \
  --jq '.[] | [.databaseId, .headSha[0:7], .headBranch, (.conclusion // .status)] | @tsv' |
while IFS="$(printf '\t')" read -r id sha branch result; do
    jobs=$(gh run view "$id" --json jobs --jq '[.jobs[] | "\(.name) \(.conclusion // .status)"] | join(", ")')
    echo "| $id | $sha | $branch | $result | $jobs |"
done
