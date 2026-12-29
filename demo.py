"""Run the same deterministic client workload against both handoff policies."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import json
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
from time import perf_counter

from shardshift import Node, Router, StaleRoute


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def expect_stale(call):
    try:
        call()
    except StaleRoute:
        return
    raise AssertionError("stale request was accepted")


def run(online):
    fixture = json.loads(Path(__file__).with_name("fixture.json").read_text())
    with TemporaryDirectory(prefix="shardshift-") as directory:
        root = Path(directory)
        with closing(Node(root / "a.db")) as a, closing(Node(root / "b.db")) as b:
            a.bootstrap(0)
            b.bootstrap(1)
            router = Router(a, b)
            stale = router.route(0)
            expected = {}
            history = {}
            acknowledged = set()
            immutable = {}
            deferred = []
            during = {}
            started = {}
            latencies = []
            other_key = fixture["other_shard_key"]

            def record(op, seq, *, confirmed=True):
                key, value, request_id = op
                require(request_id not in history, "duplicate logical mutation")
                require(seq == len(history) + 1, "unexpected commit order")
                history[request_id] = (seq, request_id, key, value)
                if confirmed:
                    acknowledged.add(request_id)
                if value is None:
                    expected.pop(key, None)
                else:
                    expected[key] = value
                if request_id.startswith("unique-"):
                    immutable[key] = value

            def submit(op):
                record(op, router.write(*op))
                if op[2] in started:
                    latencies.append((perf_counter() - started[op[2]]) * 1000)

            for key in range(fixture["initial_keys"]):
                submit((key, f"seed-{key}", f"seed-{key}"))
            lost = (fixture["lost_reply_key"], "original", "lost-reply")

            def unreliable_transport():
                router.write(*lost)
                raise TimeoutError("injected lost response after commit")

            try:
                unreliable_transport()
            except TimeoutError:
                pass

            # The client has no success response for this write until it retries.
            # Reserve its expected place in the sequential model for the later check.
            lost_seq = len(history) + 1
            record(lost, lost_seq, confirmed=False)

            batches = {}
            next_key = fixture["initial_keys"]
            for index, phase in enumerate(("snapshot", "catchup")):
                count = fixture[phase + "_writes"]
                batch = [(key, f"value-{key}", f"unique-{key}")
                         for key in range(next_key, next_key + count)]
                next_key += count
                batch.append((lost[0], phase, f"overwrite-{phase}"))
                batch.append((fixture["deleted_keys"][index], None, f"delete-{phase}"))
                batches[phase] = batch
            batches["fenced"] = [(next_key, "after-fence", "unique-fenced")]

            def client(phase):
                during[phase] = 0
                for op in batches[phase]:
                    started[op[2]] = perf_counter()
                    try:
                        submit(op)
                    except StaleRoute:
                        deferred.append(op)
                    else:
                        during[phase] += 1
                router.write(other_key, phase, f"other-{phase}")
                require(router.get(other_key) == phase, "other shard failed")
                expect_stale(lambda: b.get(0, 2))

            with ThreadPoolExecutor(max_workers=1) as pool:
                start = perf_counter()
                stats = router.move_zero(
                    online=online, on_phase=lambda phase: pool.submit(client, phase).result(10)
                )
                elapsed_ms = round((perf_counter() - start) * 1000, 3)

            require(router.route(0).node is b and router.route(0).epoch == 2,
                    "wrong owner")
            require(all(during[p] == (len(batches[p]) if online else 0)
                        for p in ("snapshot", "catchup")), "unexpected phase acceptance")
            require(during["fenced"] == 0, "accepted a write after fencing")
            expect_stale(lambda: stale.node.write(7, "stale", "late", stale.epoch))
            expect_stale(lambda: stale.node.get(7, stale.epoch))
            expect_stale(lambda: b.get(7, stale.epoch))
            for op in deferred:
                submit(op)
            workload_seconds = perf_counter() - start
            require(router.write(*lost) == lost_seq, "retry returned a new sequence")
            acknowledged.add(lost[2])
            require(router.get(lost[0]) == "catchup", "retry clobbered a later update")
            require(router.get(other_key) == "fenced", "other shard changed")

            # Check the public read path and the complete ordered mutation history.
            observed = {key: router.get(key) for key in range(next_key + 1)}
            missing = sum(observed[key] != value for key, value in immutable.items())
            require(missing == 0, "lost an acknowledged immutable write")
            require(observed == {key: expected.get(key) for key in observed},
                    "reference model mismatch")
            actual = b.changes_after(0, 0)
            require(acknowledged == history.keys(), "unconfirmed logical mutation")
            require(actual == list(history.values()), "missing or reordered mutation")
            return {
                "mode": "online" if online else "freeze-and-copy",
                **stats, "writes_accepted_by_phase": during,
                "rejected_then_retried": len(deferred),
                "acknowledged_mutations": len(acknowledged),
                "immutable_writes_checked": len(immutable),
                "lost_acknowledged_immutable_writes": missing,
                "lost_reply_retry": "original sequence, no duplicate",
                "stale_requests_rejected": 3, "reference_model": "pass",
                "handoff_ms_including_client_work": elapsed_ms,
                "phase_writes_per_second_including_retries": round(len(latencies) / workload_seconds, 1),
                "phase_write_p95_ms": round(sorted(latencies)[(95 * len(latencies) + 99) // 100 - 1], 3),
            }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runs", type=int, default=1, help="paired trials per mode")
    args = parser.parse_args()
    if args.runs < 1:
        parser.error("--runs must be positive")
    trials = [[run(False), run(True)] for _ in range(args.runs)]
    results = []
    metrics = ("handoff_ms_including_client_work", "phase_writes_per_second_including_retries",
               "phase_write_p95_ms")
    for group in zip(*trials):
        result = dict(group[0], trials=len(group))
        for metric in metrics:
            result[metric] = round(median(row[metric] for row in group), 3)
        results.append(result)
    print(json.dumps(results, indent=2))
