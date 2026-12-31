# RB-03 Too few partitions for the consumers

The group has more members than the topic has partitions. The extra members are idle, so adding consumers does not reduce the lag.

## Steps

1. Count the members and the partitions. A partition is read by only one member of a group, so members beyond that number do nothing.
2. Add partitions until there is at least one for each member. This cannot be undone, because Kafka cannot remove partitions.
3. Warn the owners of keyed topics first. New partitions change which partition a key goes to, so order across the change is lost.
4. Check that the idle members received partitions and that the lag falls.
