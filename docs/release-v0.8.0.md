# outbox v0.8.0

v0.8.0 updates table maintenance in the MySQL module. No schema migration is required.

- The default maintenance lock names include the schema: `outbox:cleanup:<schema>.<table>` and
  `outbox:partitions:<schema>.<table>`. When a name is over 64 characters, a hash replaces `<schema>.<table>`.
  Explicit `LockName` and `-lock-name` values do not change.
- A cleanup pass that ends because the caller canceled the context emits `cleanup.canceled` at debug level
  with outcome `canceled`. `Ensure` still returns the error. An expired deadline and other failures keep
  `cleanup.failed`. See the [diagnostics guide](diagnostics.md).
- Cleanup DELETEs run in `READ COMMITTED`, so new events do not wait for them. An insert that reuses the
  `DedupKey` of a row being deleted can still wait on the unique index. Counts, limits, and `DrainTimeout`
  keep their meaning. The [cleanup guide](guide.md#non-partitioned-cleanup-batch-delete) shows optional
  indexes for large tables.

Instances of v0.7.0 and v0.8.0 can run together. Their default lock names differ, so passes of both versions
can overlap. Cleanup then deletes each expired row once. A partition pass can report that a partition already
exists, and the next pass continues. To keep one lock during the update, set the previous name explicitly:
`outbox:cleanup:<table>` or `outbox:partitions:<table>`.

The command modules are released after the MySQL module.
