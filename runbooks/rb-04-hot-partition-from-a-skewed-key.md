# RB-04 Hot partition from a skewed key

One partition receives most of the messages while the others are quiet. Its consumer is overloaded and the rest have little to do.

## Steps

1. Compare the produce rate of each partition. One partition with most of the traffic means that the key is skewed.
2. Find the key that is sent most often, such as one large customer or an empty default key.
3. Change the key, for example by adding a suffix to the busiest one, so that its messages spread over several partitions.
4. Do not add partitions as the fix. All messages with the same key still go to one partition.
