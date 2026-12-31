#!/bin/sh
# Runs every test, starting the servers the tests talk to. Needs Go, and Python 3.9 to 3.13.
#
# The Spanner and BigQuery emulators come as containers, so their tests need Docker or Podman to be
# running. Or start them yourself, and give the address of Spanner's in GCP_TEST_SPANNER
# and that of BigQuery's in GCP_TEST_BIGQUERY_EMULATOR. Without either, those tests are skipped.
set -eu
cd "$(dirname "$0")"
dir=$(mktemp -d)
pids=""
containers=""
trap 'kill $pids 2>/dev/null; wait 2>/dev/null; [ -z "$containers" ] || "$engine" rm -f $containers >/dev/null; rm -rf "$dir"' EXIT
(cd testserver && go build -o "$dir/" . ./bigtable ./storage ./spanner ./secretmanager ./pubsub ./bigquery ./logging ./compute ./memorystore ./sql)

# Starts a server and prints the address it chose.
start() {
    name=$1; program=$2; shift 2
    "$dir/$program" "$@" >"$dir/$name.addr" 2>"$dir/$name.log" &
    pids="$pids $!"
    while ! [ -s "$dir/$name.addr" ]; do
        kill -0 $! 2>/dev/null || { cat "$dir/$name.log" >&2; exit 1; }
        sleep 0.05
    done
}
start plain testserver
start cut testserver
start aging testserver -max-age 250ms
start bigtable bigtable
start flaky bigtable -flaky
start secretmanager secretmanager
start pubsub pubsub
start logging logging
start compute compute
start memorystore memorystore
start sql sql
start pubsub-flaky pubsub -flaky

for engine in docker podman none; do "$engine" info >/dev/null 2>&1 && break; done
# Starts a container and prints its ID.
contain() { "$engine" run -d "$@"; }
address() { "$engine" port "$1" "$2/tcp" | head -n 1; }
if [ -z "${GCP_TEST_SPANNER:-}" ] && [ "$engine" != none ]; then
    # When two transactions conflict, the emulator normally rolls dice at each attempt over whether
    # the older one gives way, which can take minutes. The last flag makes it give way at once.
    id=$(contain -p 127.0.0.1::9010 --entrypoint ./emulator_main gcr.io/cloud-spanner-emulator/emulator:1.5.63 --host_port=0.0.0.0:9010 --abort_current_transaction_probability=100)
    containers="$containers $id"
    export GCP_TEST_SPANNER="$(address "$id" 9010)"
fi
bigquery=${GCP_TEST_BIGQUERY_EMULATOR:-}
if [ -z "$bigquery" ] && [ "$engine" != none ]; then
    id=$(contain -p 127.0.0.1::9050 ghcr.io/goccy/bigquery-emulator:0.8.1 --project=p)
    containers="$containers $id"
    bigquery=$(address "$id" 9050)
fi
if [ -n "$bigquery" ]; then
    tries=0
    until curl -sf "http://$bigquery/bigquery/v2/projects/p/datasets" >/dev/null; do
        tries=$((tries + 1))
        [ "$tries" -lt 300 ] || { echo "the BigQuery emulator did not start" >&2; exit 1; }
        sleep 0.1
    done
    start bigquery bigquery "$bigquery"
    export GCP_TEST_BIGQUERY="$(cat "$dir/bigquery.addr")"
else
    echo "SKIPPING the BigQuery tests: neither Docker nor Podman is running" >&2
fi
if [ -n "${GCP_TEST_SPANNER:-}" ]; then
    # Also waits for the emulator, and creates the instance.
    start spanner-flaky spanner "$GCP_TEST_SPANNER"
    export GCP_TEST_SPANNER_FLAKY="$(cat "$dir/spanner-flaky.addr")"
else
    echo "SKIPPING the Spanner tests: neither Docker nor Podman is running" >&2
fi

# Google's Storage emulator is a Python program, installed the first time.
venv=.testbench/34353fb
if ! [ -x "$venv/bin/gunicorn" ]; then
    # The emulator needs a gRPC that is prebuilt for these Python versions only.
    for v in 3.13 3.12 3.11 3.10 3.9 none; do command -v "python$v" >/dev/null && break; done
    [ "$v" != none ] || { echo "Google's Storage emulator needs Python 3.9 to 3.13" >&2; exit 1; }
    "python$v" -m venv "$venv"
    "$venv/bin/pip" install -q "https://github.com/googleapis/storage-testbench/archive/34353fbbb0764379aa207b24116ebae313a2946d.tar.gz" ||
        { rm -rf "$venv"; echo "could not install Google's Storage emulator" >&2; exit 1; }
fi
"$venv/bin/gunicorn" --bind=localhost:0 --threads=10 'testbench:run()' >"$dir/storage.log" 2>&1 &
pids="$pids $!"
tries=0
until url=$(grep -o 'http://[0-9.]*:[0-9]*' "$dir/storage.log") && port=$(curl -sf "$url/start_grpc?port=0"); do
    tries=$((tries + 1))
    [ "$tries" -lt 300 ] || { cat "$dir/storage.log" >&2; exit 1; }
    sleep 0.1
done
export GCP_TEST_STORAGE="localhost:$port"
start storage-flaky storage "$GCP_TEST_STORAGE"
export GCP_TEST_STORAGE_FLAKY="$(cat "$dir/storage-flaky.addr")"

export GCP_TEST_SERVER="$(cat "$dir/plain.addr")"
export GCP_TEST_SERVER_CUT="$(cat "$dir/cut.addr")"
export GCP_TEST_SERVER_AGING="$(cat "$dir/aging.addr")"
export GCP_TEST_SECRETMANAGER="$(cat "$dir/secretmanager.addr")"
export GCP_TEST_LOGGING="$(cat "$dir/logging.addr")"
export GCP_TEST_COMPUTE="$(cat "$dir/compute.addr")"
export GCP_TEST_MEMORYSTORE="$(cat "$dir/memorystore.addr")"
export GCP_TEST_SQL="$(cat "$dir/sql.addr")"
export GCP_TEST_PUBSUB="$(cat "$dir/pubsub.addr")"
export GCP_TEST_PUBSUB_FLAKY="$(cat "$dir/pubsub-flaky.addr")"
export GCP_TEST_BIGTABLE="$(cat "$dir/bigtable.addr")"
export GCP_TEST_BIGTABLE_FLAKY="$(cat "$dir/flaky.addr")"
"${BLOOD:-blood}" test "$@"
