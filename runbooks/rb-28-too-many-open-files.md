# RB-28 Too many open files

A broker logs `Too many open files` and refuses connections or stops.

## Steps

1. Compare the open files of the process with its limit.
2. Raise the limit to at least 100,000 for the service.
3. Look for clients that open connections and never close them.
