# RB-29 Network is saturated

Replication and clients compete for the network, and everything slows down together.

## Steps

1. Compare the traffic of the host with the speed of its network card.
2. Check whether a partition move or a replay is running, and throttle it.
3. Set quotas for the clients that use the most.
