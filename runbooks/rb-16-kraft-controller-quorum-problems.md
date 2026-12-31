# RB-16 KRaft controller quorum problems

Topics cannot be created or changed and leaders do not move, because the controllers have no majority.

## Steps

1. Run `kafka-metadata-quorum.sh describe --status` to see the leader and how far the others are behind.
2. Bring back enough controllers for a majority, which is 2 of 3.
3. Never format the storage of a controller while the majority is missing.
