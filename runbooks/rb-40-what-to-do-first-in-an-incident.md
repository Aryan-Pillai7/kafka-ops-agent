# RB-40 What to do first in an incident

Something is wrong with the cluster and the cause is not known.

## Steps

1. Count the brokers that are up. A missing broker explains many other symptoms.
2. Look at under-replicated partitions, then disk space, then consumer lag, in that order.
3. Change one thing at a time and write down what you did.
4. After the incident, add what you learned to these pages.
