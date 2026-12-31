# RB-15 Leaders are not balanced

After a restart, one broker leads far more partitions than the others and does most of the work.

## Steps

1. Compare the current leader of each partition with its preferred leader, the first replica in the list.
2. Run a preferred leader election with `kafka-leader-election.sh`.
3. Check that `auto.leader.rebalance.enable` is on.
