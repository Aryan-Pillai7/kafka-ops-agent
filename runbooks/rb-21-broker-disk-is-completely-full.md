# RB-21 Broker disk is completely full

A broker stopped because it could not write. It will stop again right after a start until there is space.

## Steps

1. Do not delete files in the data folder by hand. That can damage partitions.
2. Add space to the volume, or move something that is not Kafka's to another disk.
3. Start the broker, then lower the retention of the largest topics.
