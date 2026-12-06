#!/usr/bin/env bash
# Tạo 2 topic của hợp đồng chung. Chạy trên master: bash deploy/create_topics.sh
# --if-not-exists: chạy lại nhiều lần không lỗi.
set -e
for t in monitor-data monitor-commands; do
  kubectl exec kafka-0 -n kafka -- /opt/kafka/bin/kafka-topics.sh --create --if-not-exists \
    --bootstrap-server localhost:9092 --topic "$t" --partitions 2 --replication-factor 2
done
kubectl exec kafka-0 -n kafka -- /opt/kafka/bin/kafka-topics.sh --list --bootstrap-server localhost:9092
