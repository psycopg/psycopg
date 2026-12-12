#!/bin/bash

# Run the free-threading tests under ThreadSanitizer.
#
# The script is designed to run in a container providing a free-threaded
# Python built with TSan (see the tsan job in .github/workflows/tests.yml).
# It installs packages system-wide: don't run it on your own machine.
#
# The database to connect to is specified by PSYCOPG_TEST_DSN, as usual.
# Further arguments are passed to pytest.

set -euo pipefail

dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "${dir}/../.."

# Build the C extension with TSan instrumentation.
export CFLAGS="-fsanitize=thread -g"
export LDFLAGS="-fsanitize=thread"

# A data race doesn't stop the tests (halt_on_error=1 may hang pytest) but
# makes the process exit with an error.
export TSAN_OPTIONS="halt_on_error=0 exitcode=66 suppressions=${dir}/tsan_suppressions.txt"

# Only test the C implementation, only run the tests using threads, and run
# them once: a failure caused by a race is not flakiness to tolerate.
export PSYCOPG_IMPL=c
export MARKERS=free_threading
export NO_RETRY=1

apt-get update
apt-get install -y --no-install-recommends libpq5 libpq-dev

python -c "import sys; assert not sys._is_gil_enabled()"
python -m pip install "./psycopg[test]" ./psycopg_pool ./psycopg_c

# Verify that the extension tested is the instrumented one, otherwise a clean
# run would mean nothing.
so=$(cd / && python -c "import psycopg, psycopg_c._psycopg as m; print(m.__file__)")
if ! grep -q __tsan_ "$so"; then
    echo "error: the extension $so is not instrumented" >&2
    exit 1
fi

# Don't capture the output, in order to see the TSan reports.
exec "${dir}/ci_test.sh" -s -v "$@"
