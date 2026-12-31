# RB-10 Broker is down

A broker is missing from the cluster. The partitions it holds have fewer replicas in sync, and their leaders have moved to other brokers.

## Steps

1. Compare the brokers that are registered with the ones that are expected. A missing ID is the broker that is down.
2. Check that the under-replicated partitions are the ones with a replica on that broker.
3. Read the end of the broker's log and the host's log for a crash, a full disk or an out of memory kill.
4. Start the broker again. Do not restart the healthy brokers, because that could take partitions offline.
5. Wait until every replica is back in sync before any other maintenance.
