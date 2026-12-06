#!/usr/bin/env bash
# Nạp mọi file deploy/configs/<HOSTNAME>.json vào etcd key /monitor/config/<HOSTNAME>.
# Chạy trên master, từ thư mục gốc repo: bash deploy/load_configs.sh
set -e
cd "$(dirname "$0")/configs"
for f in *.json; do
  host="${f%.json}"
  kubectl exec -i etcd-0 -n etcd -- etcdctl put "/monitor/config/$host" "$(cat "$f")" >/dev/null
  echo "loaded /monitor/config/$host"
done
kubectl exec etcd-0 -n etcd -- etcdctl get --prefix /monitor/config/
