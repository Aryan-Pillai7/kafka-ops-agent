# RB-17 Rolling restart without downtime

A setting or version change needs every broker to restart, one after the other.

## Steps

1. Check that there are no under-replicated partitions before you start.
2. Restart one broker with a normal stop, so that its leaders move first.
3. Wait until every replica is in sync again, then continue with the next broker.
