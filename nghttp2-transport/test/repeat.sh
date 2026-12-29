#!/bin/sh
# Report every process exit, including failures after the application returned.
set -u
exe=$1
repeats=$2
shift 2
i=0
failures=0
while [ "$i" -lt "$repeats" ]; do
    i=$((i + 1))
    if "$exe" "$@"; then
        rc=0
    else
        rc=$?
        failures=$((failures + 1))
    fi
    printf 'workers=%s mode=%s iteration=%s exit=%s\n' "${IDRIS2_ASYNC_THREADS:-default}" "$*" "$i" "$rc"
done
printf 'failures=%s/%s\n' "$failures" "$repeats"
[ "$failures" -eq 0 ]
