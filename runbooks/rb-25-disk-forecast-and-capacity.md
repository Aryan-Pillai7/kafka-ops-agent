# RB-25 Disk forecast and capacity

Disk use grows slowly and will reach the limit in days or weeks.

## Steps

1. Multiply the write rate by the retention time and the replication factor. This is the space needed.
2. Keep at least 20 percent free for a broker failure and for partition moves.
3. Turn on compression in producers before buying disks.
