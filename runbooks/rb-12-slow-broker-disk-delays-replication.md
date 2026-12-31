# RB-12 Slow broker disk delays replication

Replicas drop out of sync and return again and again on one broker, and its disk is busy.

## Steps

1. Check whether the out of sync replicas share one broker.
2. Look at the disk's wait time on that host.
3. Move busy partitions to other brokers, or replace the disk.
4. Avoid raising `replica.lag.time.max.ms` to hide the problem.
