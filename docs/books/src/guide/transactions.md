# Transactions and Pub/Sub

## Transactions

`MULTI` queues commands and `EXEC` runs them back to back. A command that fails does not
undo the ones before it. `WATCH` makes `EXEC` return nil if a watched key changed.

Changes are logged between `MULTI` and `EXEC`, so after a crash, or on a replica, all of
them apply or none do.

## Pub/Sub

`SUBSCRIBE`, `PSUBSCRIBE` and `PUBLISH` work as in Redis. Messages are not stored: only
current subscribers get them. A subscriber more than 32 MiB behind is dropped.
Subscribers on a replica also get the primary's messages. Changes to keys can be
published too; see [Commands](../reference/commands.md#keyspace-notifications).
