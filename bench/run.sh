#!/bin/bash
# Reproduces docs/benchmarks.md. Build first: cargo build --release -p indimqd --bin indimqd --examples
# Run from the repository root; writes one JSON line per scenario to $OUT (default bench-results.jsonl).
mkdir -p /tmp/indimq-bench
B=${B:-target/release}
out=${OUT:-bench-results.jsonl}; : > $out
run() { name=$1; shift
  pkill -f "indimqd -c bench/indimq-bench.toml"; sleep 0.5; rm -rf /tmp/indimq-bench/*
  ($B/indimqd -c bench/indimq-bench.toml > /tmp/bd.log 2>&1 &); sleep 1.5
  pid=$(pgrep -f "indimqd -c bench/indimq-bench.toml")
  idle=$(grep VmRSS /proc/$pid/status | awk '{print $2}')
  r=$(timeout 90 $B/examples/loadtest "$@" --addr 127.0.0.1:18830 --pid $pid)
  echo "{\"name\":\"$name\",\"idle_rss_kb\":$idle,\"r\":$r}" >> $out
}
run q0_4_1 throughput --pubs 4 --subs 1 --size 64 --qos 0 --secs 10
run q0_4_4 throughput --pubs 4 --subs 4 --size 64 --qos 0 --secs 10
# QoS 1 at fixed publish rates (total, all publishers): the highest rate with no backlog is the sustained capacity
run q1_4_1_400k throughput --pubs 4 --subs 1 --size 64 --qos 1 --secs 10 --rate 400000
run q1_4_4_250k throughput --pubs 4 --subs 4 --size 64 --qos 1 --secs 10 --rate 250000
run q1_2_2_1k_100k throughput --pubs 2 --subs 2 --size 1024 --qos 1 --secs 10 --rate 100000
run v5_q0_4_4 throughput --pubs 4 --subs 4 --size 64 --qos 0 --secs 10 --proto 5
run lat_q1_20k throughput --pubs 4 --subs 4 --size 64 --qos 1 --secs 10 --rate 20000
run conns_10k conns --n 10000 --rate 2000
pkill -f "indimqd -c bench/indimq-bench.toml"
