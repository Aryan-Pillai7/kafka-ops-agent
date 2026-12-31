# RB-13 Partition is offline

A partition has no leader, so nobody can read from it or write to it. Every broker with an in-sync replica is down.

## Steps

1. List the partitions without a leader and the brokers that hold their replicas.
2. Start the broker that was last in sync first. It has all the acknowledged messages.
3. Use an unclean leader election only if that broker is lost. It drops the messages that the new leader does not have.
