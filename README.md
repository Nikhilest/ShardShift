# Live Database Shard Migration Simulator

*Repository identifier: ShardShift · Version 1*

A local key-value service that transfers a shard while clients continue writing. A router and two storage nodes run in one Python process. Each node owns a separate SQLite database on disk. The demo runs both migration policies against the same synthetic workload and checks the results.

This AI-assisted V1 uses synthetic data and controlled fault injection. The results below come from local experiments.

## Run locally

Use Python 3.10 or newer with the standard library's SQLite module. The recorded trials used Python 3.14.2 and SQLite 3.50.4 on Windows. From the repository root, run these commands. Substitute `python3` if that is your Python 3 executable.

```sh
python -B demo.py
python -B -m unittest -v
python -B demo.py --runs 5
```

The demo prints JSON. A failed check raises an exception and exits with a nonzero status. Each trial creates fresh temporary databases and closes them before cleanup. The commands leave the recorded results in `results.json` intact.

## What happens during the move

Keys 0–9999 start on A and keys 10000–19999 start on B. The router moves the first shard to B. `Router.get` returns a string or None. `Router.write` takes a key, a string or None for deletion, and a request ID unique within that shard. It returns the committed sequence number. A retry uses the same ID and payload.

1. A serializes operations under a node lock. A write checks ownership, appends its log record, changes the value and advances the sequence in one SQLite transaction. The caller receives success after commit. The log doubles as the receipt table.
2. A separate WAL reader pins a snapshot at sequence 257. It reads the key-value rows and receipts in that same transaction. A client thread writes while this view remains open.
3. B installs the snapshot as staging data. It replays 18 later records in order. A second batch of 18 writes reaches A after this first replay.
4. A takes the same lock used by writers and commits a durable freeze at sequence 293. A late request gets a retryable `StaleRoute`. B applies the remaining records and checks that its position equals the freeze position before activation.
5. B serves epoch 2 and the router publishes that route. A keeps its frozen copy. The client retries the deferred write at B, reaching sequence 294.

The baseline freezes A before taking the snapshot. Both modes use the same durability settings, log, client operations and verification.

## Why an acknowledged write survives this handoff

A committed write either belongs to the pinned view or has a later sequence. A writer that wins the lock before the freeze commits before the final position is read. One that arrives later sees the frozen state. B applies a contiguous sequence through that final position before serving clients. This argument assumes one migration coordinator, intact databases and a successful handoff.

The demo injects a timeout after a real commit on A. The client retries on B after two newer writes to the same key. B returns the original sequence and preserves the newest value. The test suite also delays a cached route until after cutover and reopens both databases to check the stored fence and receipt.

## Observed results

Five paired local trials using `demo.py --runs 5`. All eight unit tests passed. The counts below apply to each trial. Timing columns report the median of five per-trial measurements.

| Metric | Freeze and copy | Live migration |
| --- | ---: | ---: |
| Writes accepted during snapshot and catch-up | 0 | 36 |
| Rejected and retried after the move | 37 | 1 |
| Acknowledged mutations on the moved shard | 294 | 294 |
| Missing immutable writes | 0 of 33 | 0 of 33 |
| Handoff elapsed time | 107.105 ms | 172.325 ms |
| Phase writes per second including retries | 189.5 | 212.7 |
| Phase write p95 including retries | 91.612 ms | 3.708 ms |

The client model checks all 294 ordered mutations, including overwrites, deletes and the confirmed retry. It compares every fixture key through the router and separately checks 33 unique writes that should survive unchanged. The 37 phase writes exclude initial seeding, the dropped reply and unrelated shard traffic.

The harness pauses the migration at three explicit points to run client batches. It retries rejected requests after cutover. Handoff time includes the client work performed at those points. Throughput divides 37 completed writes by elapsed time from migration start through deferred retries. The nearest-rank p95 uses the 36th of 37 sorted latencies from first attempt to acknowledgement. With one deferred write, that percentile excludes the slowest write. These measurements describe this small schedule on this machine. The live handoff took longer while serving more requests during the transfer.

## Limits and next steps

- One in-process router, a single one-way migration and local disk files. Client threads exercise real SQLite concurrency. Network and response faults are simulated.
- The router map lives in memory. A process crash midway through migration can strand a shard. Reopening a node preserves its fence and receipts, but there is no automatic coordinator recovery or failover.
- Snapshots and log batches fit in memory. The full log and frozen source copy remain on disk. The two replay passes suit the fixed workload. Sustained writes could leave a large final batch.
- Cross-shard transactions, replication, disk loss and production availability guarantees are out of scope. The sequential fixture and concurrent tests provide bounded evidence. They do not check arbitrary histories for linearizability.

Next, persist migration intent and phase, then kill and restart the coordinator at each boundary. Follow that with a concurrent history checker and a sustained workload that measures backlog, p99 latency and cutover duration.

## References

The snapshot and log boundary draws on [Debezium's PostgreSQL connector](https://debezium.io/documentation/reference/stable/connectors/postgresql.html). The temporary source freeze follows the pattern described in [Vitess resharding](https://vitess.io/docs/25.0/reference/vreplication/reshard/). The local read view uses [SQLite WAL](https://www.sqlite.org/wal.html).
