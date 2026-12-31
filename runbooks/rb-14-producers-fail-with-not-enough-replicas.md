# RB-14 Producers fail with not enough replicas

Writes with `acks=all` are refused because fewer replicas are in sync than `min.insync.replicas` asks for.

## Steps

1. Compare the number of in-sync replicas with `min.insync.replicas` of the topic.
2. Bring back the missing broker. That is the real fix.
3. Lower `min.insync.replicas` only as a last resort, since a second failure could then lose messages.
4. Keep it below the replication factor. If both are equal, one broker down stops every write.
