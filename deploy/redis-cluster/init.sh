#!/bin/sh
set -eu

NODES="${NODES:-redis-node-0 redis-node-1 redis-node-2 redis-node-3 redis-node-4 redis-node-5}"
PORT="${PORT:-6379}"
FIRST="${NODES%% *}"

cluster_ok() {
  redis-cli -h "$FIRST" -p "$PORT" cluster info | grep -q cluster_state:ok
}

if cluster_ok; then
  echo "CLUSTER READY (already created)"
  exit 0
fi

addrs=""
for node in $NODES; do
  ip=$(getent hosts "$node" | awk '{print $1}')
  addrs="$addrs $ip:$PORT"
done

redis-cli --cluster create $addrs --cluster-replicas 1 --cluster-yes

until cluster_ok; do
  sleep 0.5
done

for node in $NODES; do
  if redis-cli -h "$node" -p "$PORT" info replication | grep -q role:slave; then
    until redis-cli -h "$node" -p "$PORT" info replication | grep -q master_link_status:up; do
      sleep 0.5
    done
  fi
done

echo "CLUSTER READY"
