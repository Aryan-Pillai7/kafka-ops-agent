# RB-11 Replication throttle left behind

All brokers are up, but some replicas stay out of sync and catch up very slowly. A limit from an earlier partition move is still set.

## Steps

1. Check that every broker is up. If one is missing, treat that first.
2. Look for `leader.replication.throttled.rate` and `follower.replication.throttled.rate` in the settings of the brokers.
3. Look for `follower.replication.throttled.replicas` in the settings of the topics that are out of sync.
4. Remove the throttle from the topic and the brokers once no partition move is running.
5. Watch the replicas return to sync. Network use rises for a while.
