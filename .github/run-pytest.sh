#!/usr/bin/env bash
# Run pytest and report each failing test as a GitHub annotation, so failures
# are visible on the run page without opening the job log.
set -o pipefail
pytest -v -rfE "$@" 2>&1 | tee pytest-output.txt
status=$?
grep -E '^(FAILED|ERROR) ' pytest-output.txt | while IFS= read -r line; do
  echo "::error title=pytest::${line}"
done
exit $status
