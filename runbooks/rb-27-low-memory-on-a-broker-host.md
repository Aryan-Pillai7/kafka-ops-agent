# RB-27 Low memory on a broker host

The Linux host has little available memory. The page cache shrinks and reads come from the disk.

## Steps

1. Look at available memory, not free memory. A page cache that uses the rest is normal.
2. Check the host's log for the out of memory killer.
3. Keep the heap small, about 6 GB, and leave the rest to the page cache.
