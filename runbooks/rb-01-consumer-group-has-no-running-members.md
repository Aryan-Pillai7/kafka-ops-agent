# RB-01 Consumer group has no running members

A group's lag grows, nothing is being committed and the group has no members. The consumer has crashed, was stopped, or was never started after a deploy.

## Steps

1. Describe the group. Zero members and the state `Empty` mean that no consumer is connected.
2. Check that producers still write to the topic, so that the lag is real and not left over from a retired group.
3. Read the last lines of the consumer's log for the reason it stopped, such as an out of memory kill or a failed login.
4. Restart the consumer. It continues from its last committed offset, so messages may be handled twice but are not skipped.
5. Watch the lag for a few minutes. If the consumer stops again, fix the cause in the log before another restart.
