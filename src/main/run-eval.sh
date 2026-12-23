#!/usr/bin/env bash

#
# run the eval app on the shards in evals/, and kill one of the three
# workers partway through to show that the job still finishes.
#

cd "$(dirname "$0")" || exit 1

(cd ../mrapps && go build -buildmode=plugin eval.go) || exit 1
go build mrcoordinator.go || exit 1
go build mrworker.go || exit 1

# run in a fresh sub-directory.
rm -rf mr-tmp
mkdir mr-tmp || exit 1
cd mr-tmp || exit 1

../mrcoordinator ../evals/*.jsonl &
coordinator=$!
sleep 1

../mrworker ../../mrapps/eval.so &
victim=$!
../mrworker ../../mrapps/eval.so &
../mrworker ../../mrapps/eval.so &

sleep 1.5
echo "*** killing worker $victim; its task is retried when the 10s lease expires"
kill -9 $victim

wait $coordinator
wait

echo "*** results"
sort mr-out-*
echo "*** $(cat ../evals/*.jsonl | grep -c .) cases, $(grep -c . eval-calls.log) model calls"
