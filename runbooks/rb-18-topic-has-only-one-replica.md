# RB-18 Topic has only one replica

A topic was created with a replication factor of 1. It goes offline whenever its broker does.

## Steps

1. List the topics with a replication factor of 1.
2. Write a reassignment with 3 replicas for each partition and apply it with a throttle.
3. Verify the reassignment, which also removes the throttle.
