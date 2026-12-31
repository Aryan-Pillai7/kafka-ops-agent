# RB-39 Metrics are missing

Dashboards are empty or an answer about the cluster has no numbers.

## Steps

1. Open the targets page of Prometheus and look for one that is down.
2. Check that the exporter can reach at least one broker.
3. Do not read missing numbers as healthy. Use the Kafka admin tools until the metrics are back.
