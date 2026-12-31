# RB-06 Constant rebalancing of a consumer group

Members keep joining and leaving, and the whole group pauses each time. Throughput drops although every consumer looks healthy.

## Steps

1. Look for repeated join and leave messages in the consumer's log.
2. Compare the time to handle one poll with `max.poll.interval.ms`. A member that takes longer is removed from the group.
3. Lower `max.poll.records`, or raise `max.poll.interval.ms`, so that one poll always finishes in time.
4. Use the cooperative assignor, so that a rebalance only moves the partitions that change owner.
