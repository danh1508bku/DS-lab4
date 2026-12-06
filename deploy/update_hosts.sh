#!/usr/bin/env bash
# Ghi IP hiện tại của kafka-0, kafka-1, etcd-0 vào /etc/hosts (xóa dòng cũ trước).
# Chạy trên master bằng root:  bash deploy/update_hosts.sh
# Trên worker: chạy script này sẽ không có kubectl -> copy 3 dòng in ra cuối cùng sang /etc/hosts của worker.
set -e
line() {  # $1=pod $2=namespace $3=service
  ip=$(kubectl get pod "$1" -n "$2" -o jsonpath='{.status.podIP}')
  [ -n "$ip" ] || { echo "pod $1 chưa có IP" >&2; exit 1; }
  echo "$ip $1 $1.$3.$2.svc.cluster.local"
}
NEW=$(line kafka-0 kafka kafka-service; line kafka-1 kafka kafka-service; line etcd-0 etcd etcd-service)
sed -i '/ kafka-0 \| kafka-1 \| etcd-0 /d' /etc/hosts
echo "$NEW" >> /etc/hosts
echo "/etc/hosts updated:"; echo "$NEW"
