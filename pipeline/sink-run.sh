#!/bin/sh
# sink-run.sh RATE SECONDS NAME [SETTINGS [TROUBLE [PAYMENTS [LISTEN]]]]
# A fresh pipeline with the real Iceberg connector and the stand-in reader side by side. The saved
# tables end up in data/lake/NAME. TROUBLE comes halfway: kill, giant, column, or calm for none.
# LISTEN is how many seconds to go on after the first payment beyond SECONDS.
set -e
export MSYS_NO_PATHCONV=1
dc() { docker compose -f pipeline/compose.yaml "$@" > /dev/null 2>&1; }
# Connect refuses settings until its worker has joined its group.
send() {
  for _ in $(seq 30); do
    curl -sf -X PUT -H "Content-Type: application/json" -d @pipeline/$2 localhost:8841/connectors/$1/config > /dev/null && return
    sleep 1
  done
  echo "Connect did not accept $2" >&2
  return 1
}
dc down -v
dc up -d --pull never
until curl -sf localhost:8841/connectors > /dev/null; do sleep 1; done
docker exec halfpay-postgres-1 psql -q -U postgres -d bank -f /pipeline/tables.sql
send bank connector.json
docker cp data/build/Cuts.class halfpay-kafka-1:/tmp/Cuts.class > /dev/null
sleep 4
# A few payments create the topics before anything subscribes to them.
docker exec halfpay-postgres-1 pgbench -n -U postgres -d bank -f /pipeline/pay.sql -t 3 > /dev/null 2>&1
send sink "${4:-sink.json}"
sleep 6
case "$5" in
  kill) (sleep $((4 + $2 / 2)) && docker kill halfpay-connect-1 && sleep 2 && docker start halfpay-connect-1) > /dev/null & ;;
  giant) (sleep $((4 + $2 / 2)) && docker exec halfpay-postgres-1 psql -q -U postgres -d bank -f /pipeline/giant.sql) & ;;
  column) (sleep $((4 + $2 / 2)) && docker exec halfpay-postgres-1 psql -q -U postgres -d bank -c "ALTER TABLE payments ADD COLUMN note text DEFAULT 'new'") & ;;
esac
PAY="${6:-pay.sql}" LISTEN=${7:-8} sh pipeline/run.sh "$1" "$2" "$3"
curl -s localhost:8841/connectors/sink/status | grep -oE '"state":"[A-Z]+"' | tr '\n' ' '
rm -rf "data/lake/$3"
mkdir -p data/lake
docker cp halfpay-connect-1:/tmp/warehouse "data/lake/$3" > /dev/null
