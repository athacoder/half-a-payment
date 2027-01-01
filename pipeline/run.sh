#!/bin/sh
# run.sh RATE SECONDS NAME: pay at RATE a second while a reader records every possible cut.
export MSYS_NO_PATHCONV=1
docker exec halfpay-kafka-1 java -cp "/opt/kafka/libs/*:/tmp" Cuts $(($2 + ${LISTEN:-8})) 2>/dev/null > "data/$3.csv" &
sleep 4
docker exec halfpay-postgres-1 pgbench -n -U postgres -d bank -f /pipeline/${PAY:-pay.sql} -R "$1" -c 8 -j 2 -T "$2" 2>&1 | grep -E "tps|latency average|failed"
wait
