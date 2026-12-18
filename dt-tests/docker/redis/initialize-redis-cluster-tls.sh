#!/bin/sh
# Purpose: assign all hash slots and join three running TLS nodes into a Redis Cluster.
# One-shot entrypoint for redis-tls-*-init; waits for nodes before configuring the
# cluster and must finish before E2E tests. Args: <node1-tls-port> <node2-tls-port>
# <node3-tls-port> <node2-bus-port> <node3-bus-port>. Env: DT_IT_HOST_IP.
set -eu

NODE1_PORT=${1:?First node TLS port is required}
NODE2_PORT=${2:?Second node TLS port is required}
NODE3_PORT=${3:?Third node TLS port is required}
NODE2_BUS_PORT=${4:?Second node bus port is required}
NODE3_BUS_PORT=${5:?Third node bus port is required}
export REDISCLI_AUTH=123456

redis_cli() {
  port="$1"
  shift
  redis-cli --tls --insecure --cert /tls/client/client.crt --key /tls/client/client.key \
    -h "${DT_IT_HOST_IP:?DT_IT_HOST_IP is required}" -p "$port" "$@"
}

until redis_cli "$NODE1_PORT" ping \
  && redis_cli "$NODE2_PORT" ping \
  && redis_cli "$NODE3_PORT" ping; do
  sleep 1
done

cluster_info() {
  response=$(redis_cli "$1" cluster info) || return 1
  printf '%s\n' "$response" | tr -d '\r'
}

node_ready() {
  info=$(cluster_info "$1") || return 1
  for field in cluster_state:ok cluster_slots_assigned:16384 cluster_slots_ok:16384 cluster_known_nodes:3; do
    printf '%s\n' "$info" | grep -Fxq "$field" || return 1
  done
}

# A peer can still be converging when the slots have already been assigned.
initial_info=$(cluster_info "$NODE1_PORT")
if ! printf '%s\n' "$initial_info" | grep -Fxq 'cluster_slots_assigned:16384'; then
  redis_cli "$NODE1_PORT" cluster addslots $(seq 0 5460)
  redis_cli "$NODE2_PORT" cluster addslots $(seq 5461 10922)
  redis_cli "$NODE3_PORT" cluster addslots $(seq 10923 16383)
  redis_cli "$NODE1_PORT" cluster set-config-epoch 1
  redis_cli "$NODE2_PORT" cluster set-config-epoch 2
  redis_cli "$NODE3_PORT" cluster set-config-epoch 3
  redis_cli "$NODE1_PORT" cluster meet "$DT_IT_HOST_IP" "$NODE2_PORT" "$NODE2_BUS_PORT"
  redis_cli "$NODE1_PORT" cluster meet "$DT_IT_HOST_IP" "$NODE3_PORT" "$NODE3_BUS_PORT"
fi

for _ in $(seq 1 10); do
  pending=""
  for node_port in "$NODE1_PORT" "$NODE2_PORT" "$NODE3_PORT"; do
    if ! node_ready "$node_port"; then
      pending="$pending $node_port"
    fi
  done
  if [ -z "$pending" ]; then
    exit 0
  fi
  sleep 2
done

for node_port in $pending; do
  echo "Redis TLS cluster node at ${DT_IT_HOST_IP}:${node_port} failed to become ready" >&2
  redis_cli "$node_port" cluster nodes || true
  redis_cli "$node_port" cluster info || true
done
exit 1
