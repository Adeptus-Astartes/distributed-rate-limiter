#!/bin/sh
set -eu

PORTS="${CLUSTER_PORTS:-7100 7101 7102 7103 7104 7105}"
ANNOUNCE_IP="${CLUSTER_ANNOUNCE_IP:-127.0.0.1}"

bus_port=17000
for port in $PORTS; do
  mkdir -p "/data/$port"
  redis-server \
    --port "$port" \
    --cluster-port "$bus_port" \
    --bind 0.0.0.0 \
    --protected-mode no \
    --cluster-enabled yes \
    --cluster-config-file "/data/$port/nodes.conf" \
    --cluster-node-timeout 3000 \
    --cluster-announce-ip "$ANNOUNCE_IP" \
    --cluster-bus-port-protected-mode no \
    --appendonly no \
    --save "" \
    --repl-diskless-sync-delay 0 \
    --dir "/data/$port" \
    --logfile "/data/$port/redis.log" \
    --daemonize yes
  bus_port=$((bus_port + 1))
done

nodes=""
for port in $PORTS; do
  until redis-cli -p "$port" ping >/dev/null 2>&1; do sleep 0.1; done
  nodes="$nodes $ANNOUNCE_IP:$port"
done

# shellcheck disable=SC2086
redis-cli --cluster create $nodes --cluster-replicas 1 --cluster-yes >/dev/null

for port in $PORTS; do
  until redis-cli -p "$port" cluster info | grep -q "cluster_state:ok"; do sleep 0.2; done
done

for port in $PORTS; do
  if redis-cli -p "$port" role | head -1 | grep -q slave; then
    until redis-cli -p "$port" info replication | grep -q "master_link_status:up"; do sleep 0.2; done
  fi
done

echo "CLUSTER READY"
exec tail -F /data/*/redis.log
