#!/usr/bin/env python3
"""Run repeatable lookup and fault experiments against real node processes."""
import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import random
import re
import shutil
import selectors
import signal
import subprocess
import time


def write_json(path, value):
    path.write_text(json.dumps(value, indent=2) + "\n")


def source_info():
    sources = sorted([*Path("cmd").rglob("*.go"), *Path("internal").rglob("*.go"),
                      Path("go.mod"), Path("go.sum")])
    digest = hashlib.sha256()
    for source in sources:
        digest.update(str(source).encode() + b"\0" + hashlib.sha256(source.read_bytes()).digest())

    def git(*args):
        return subprocess.run(["git", *args], capture_output=True, text=True, check=False).stdout.strip()

    return {"source_sha256": digest.hexdigest(), "git_head": git("rev-parse", "HEAD") or None,
            "git_status": git("status", "--short").splitlines()}


class Peer:
    def __init__(self, binary, config, log, namespace=None):
        prefix = ["nsenter", "-t", str(namespace), "-n", "--"] if namespace else []
        with log.open("wb") as stderr:
            self.process = subprocess.Popen(
                prefix + [binary, "--config", config, "--experiment-stdio"],
                stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=stderr,
            )
        self.log = log

    def receive(self):
        with selectors.DefaultSelector() as selector:
            selector.register(self.process.stdout, selectors.EVENT_READ)
            if not selector.select(60):
                raise TimeoutError(f"No response from {self.log}")
        line = self.process.stdout.readline()
        if not line:
            raise RuntimeError(f"Node stopped. Read {self.log}")
        return json.loads(line)

    def send(self, operation, **params):
        request = json.dumps({"operation": operation, **params}).encode()
        self.process.stdin.write(request + b"\n")
        self.process.stdin.flush()

    def request(self, operation, **params):
        self.send(operation, **params)
        return self.receive()

    def stop(self):
        if self.process.poll() is None:
            self.process.stdin.close()
            try:
                self.process.wait(timeout=3)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait()
        self.process.stdout.close()


def run(args, topology, repeat):
    directory = args.output / f"{topology}-{repeat:02d}"
    subprocess.run(["bash", "scripts/gen_configs.sh", topology, str(directory)], check=True)
    logs = directory / "logs"
    logs.mkdir()
    configs = sorted((directory / "configs").glob("*.yaml"))
    for config in configs:
        content = config.read_text().replace("log_level: INFO", "log_level: DEBUG")
        if args.namespaces:
            index = int(config.stem.split("-")[1])
            content = re.sub(r'127\.0\.0\.1:(91[0-9]{2})',
                             lambda match: f"10.70.0.{int(match[1])-9100}:{match[1]}", content)
            content = content.replace("127.0.0.1", f"10.70.0.{index}")
        config.write_text(content + f"relay_selection: {args.relay_selection}\n")
    if args.identity_source or topology != args.topologies[0]:
        reference = (args.identity_source / f"{topology}-{repeat:02d}" if args.identity_source
                     else args.output / f"{args.topologies[0]}-{repeat:02d}") / "state"
        for config in configs:
            state = directory / "state" / config.stem
            state.mkdir(parents=True)
            shutil.copy2(reference / config.stem / "identity.key", state / "identity.key")
    manifest = {
        "start_utc": datetime.now(timezone.utc).isoformat(),
        "time_base": "monotonic nanoseconds; lookup duration from Go monotonic clock",
        **args.source_info,
        "binary_sha256": args.binary_sha256,
        "bootstrap": topology, "repeat": repeat, "seed": args.seed + repeat,
        "n": 21, "k": 4, "alpha": 3, "r": 3,
        "control_round_size": 20, "stability_window_seconds": args.window,
        "connect_timeout_ms": 3000, "read_timeout_ms": 5000, "ping_timeout_ms": 5000,
        "underlay": args.underlay, "relay_selection": args.relay_selection,
    }
    write_json(directory / "manifest.json", manifest)
    rng = random.Random(manifest["seed"])
    peers, ids = {}, {}
    labels = [p.stem for p in configs]
    pairs = [(a, b) for a in labels for b in labels if a != b]
    rng.shuffle(pairs)
    controls = pairs[:20]
    start = time.monotonic_ns()

    with (directory / "events.jsonl").open("w", buffering=1) as events:
        def record(event, **data):
            events.write(json.dumps({"event": event, "elapsed_ns": time.monotonic_ns() - start, **data}) + "\n")

        def request(label, operation, **fields):
            before = time.monotonic_ns()
            response = peers[label].request(operation, **fields)
            record(operation, node=label, request=fields, response=response,
                   duration_ns=time.monotonic_ns() - before)
            return response

        def lookup(a, b, phase):
            before = time.monotonic_ns()
            result = peers[a].request("lookup", target=ids[b])
            record("lookup", phase=phase, initiator=a, target=b,
                   response=result, duration_ns=time.monotonic_ns() - before)
            return result

        def snapshot():
            return {label: peers[label].request("table") for label in labels}

        try:
            for config in configs:
                label = config.stem
                index = int(label.split("-")[1])
                namespace = args.namespaces[int(index > 10)] if args.namespaces else None
                peers[label] = Peer(args.binary, config, logs / f"{label}.jsonl", namespace)
                ids[label] = peers[label].receive()["self_id"]
                record("started", node=label, node_id=ids[label])
            previous, previous_count = 0, 0
            converged = False
            for round_no in range(1, 9):
                successes = sum(lookup(a, b, "convergence")["success"] for a, b in controls)
                tables = snapshot()
                count = sum(t["table_size"] for t in tables.values())
                relative_change = abs(count - previous_count) / max(1, previous_count)
                record("round", round=round_no, successes=successes,
                       total_contacts=count, relative_change=relative_change)
                if successes >= 19 and previous >= 19 and relative_change <= 0.10:
                    converged = True
                    record("converged", round=round_no)
                    break
                previous, previous_count = successes, count
                time.sleep(args.window)
            write_json(directory / "tables.json", tables)
            if args.underlay == "restricted":
                lookup("node-10", "node-11", "restricted_ip_pair")
                lookup("node-10", "node-12", "permitted_ip_pair")
            non_full = sum(len({c["node_id"] for c in t["contacts"]}) < 20 for t in tables.values())
            bucket_sizes = {}
            for label, table in tables.items():
                counts = {}
                for contact in table["contacts"]:
                    bucket = (int(table["self_id"], 16) ^ int(contact["node_id"], 16)).bit_length() - 1
                    counts[bucket] = counts.get(bucket, 0) + 1
                bucket_sizes[label] = counts
            write_json(directory / "buckets.json", bucket_sizes)
            tested = successful = 0
            for a, b in pairs:
                table = peers[a].request("table")
                if any(c["node_id"] == ids[b] for c in table["contacts"]):
                    continue
                result = lookup(a, b, "target_absent")
                if result["target_in_table_before"]:
                    continue
                tested += 1
                responders = set(result["responders_hex"] or [])
                successful += bool(result["success"] and responders - {ids[b]}
                                   and result["iterations"] >= 2)
                if tested >= args.lookups:
                    break

            seed = labels[0]
            publisher = labels[-1]
            alias = f"probe-{topology}-{repeat}"
            record_copy = request(publisher, "put", alias=alias)
            key = hashlib.sha256(f"alias:{alias}".encode()).hexdigest()

            def stored(label):
                with peers[label].log.open() as log:
                    return any(row.get("msg") == "stored record" and row.get("key") == key
                               for row in map(json.loads, log))

            replicas = [label for label in labels if stored(label)]
            record("replicas", nodes=replicas, key=key)
            peers[seed].stop()
            record("stop", node=seed, fault="seed")
            after_seed = any(lookup(a, b, "after_seed")["success"]
                             for a, b in pairs if seed not in (a, b))
            live = set(labels) - {seed}
            readers = sorted(live - set(replicas) - {publisher})

            def read_from_network():
                if "alias" not in record_copy:
                    return False
                for reader in readers.copy():
                    readers.remove(reader)
                    if request(reader, "get", alias=alias) == record_copy:
                        return True
                return False

            value_after_seed = read_from_network()
            holders = [label for label in replicas if label in live]
            value_after_holder = candidate_failed = False
            if holders:
                holder, candidate_failed = stop_lookup_candidate(
                    peers, ids, pairs, live, holders, record, args.namespaces)
                live.remove(holder)
                value_after_holder = read_from_network()

            tunnel = run_tunnel(request, record, peers, ids, live, repeat, directory)
            summary = dict(converged=converged, non_full=non_full, target_absent=tested,
                           multihop_success=successful, find_node_after_seed=after_seed,
                           find_value_after_seed=value_after_seed, replicas=len(replicas),
                           find_value_after_holder=value_after_holder, candidate_failure=candidate_failed, **tunnel)
            traffic = {"data_records_bytes": 0, "control_records_bytes": 0,
                       "ake_bytes": 0, "record_crypto_bytes": 0, "frame_header_bytes": 0}
            skipped = 0
            for peer in peers.values():
                with peer.log.open() as stream:
                    for line in stream:
                        try:
                            row = json.loads(line)
                        except json.JSONDecodeError:
                            skipped += 1
                            continue
                        if row.get("msg") == "handshake bytes sent":
                            traffic["ake_bytes"] += row["size"]
                        if row.get("msg") == "frame sent":
                            traffic["record_crypto_bytes"] += 32
                            traffic["frame_header_bytes"] += 24
                            kind = "data" if row["type"] == 0x12 else "control"
                            traffic[f"{kind}_records_bytes"] += row["size"] + 56
            protected = traffic["data_records_bytes"] + traffic["control_records_bytes"]
            traffic["control_fraction"] = traffic["control_records_bytes"] / max(1, protected)
            traffic["control_fraction_with_ake"] = (traffic["control_records_bytes"] + traffic["ake_bytes"]) / max(1, protected + traffic["ake_bytes"])
            traffic["non_json_log_lines"] = skipped
            write_json(directory / "traffic.json", traffic)
            write_json(directory / "summary.json", summary)
            print(topology, repeat, summary, flush=True)
            return (converged and non_full >= 17 and tested == successful == args.lookups
                    and after_seed and value_after_seed and len(replicas) == 3 and value_after_holder
                    and candidate_failed and tunnel["tunnel_recovered"] and tunnel["warm_messages"] >= 30
                    and tunnel["pool_size"] >= 3 and tunnel["verified_files"] == 2)
        finally:
            for peer in peers.values():
                peer.stop()


def stop_lookup_candidate(peers, ids, pairs, live, holders, record, namespaces):
    for a, b in pairs:
        if a not in live or b not in live:
            continue
        origin = peers[a]
        table = origin.request("table")
        target = int(ids[b], 16)
        closest = sorted(table["contacts"], key=lambda c: int(c["node_id"], 16) ^ target)[:3]
        candidates = {contact["node_id"] for contact in closest}
        holder = next((h for h in holders if h not in (a, b) and ids[h] in candidates), None)
        if not holder:
            continue
        index = int(holder.split("-")[1])
        host = f"10.70.0.{index}" if namespaces else "127.0.0.1"
        address = f"{host}:{9100 + index}"
        candidate = peers[holder]
        with origin.log.open() as log:
            log.seek(0, 2)
            candidate.process.send_signal(signal.SIGSTOP)
            try:
                proc_status = Path(f"/proc/{candidate.process.pid}/status")
                stop_deadline = time.monotonic() + 2
                while True:
                    state = next(line for line in proc_status.read_text().splitlines()
                                 if line.startswith("State:")).split()[1]
                    if state in {"T", "t"}:
                        break
                    if time.monotonic() >= stop_deadline:
                        raise TimeoutError(f"{holder} did not enter SIGSTOP state")
                    time.sleep(0.001)
                before = time.monotonic_ns()
                origin.send("lookup", target=ids[b])
                deadline = time.monotonic() + 2
                issued = False
                while time.monotonic() < deadline:
                    line = log.readline()
                    if not line:
                        time.sleep(0.001)
                        continue
                    event = json.loads(line)
                    if event.get("msg") == "rpc send" and event.get("type") == 3 and event.get("addr") == address:
                        issued = True
                        break
                candidate.process.kill()
                candidate.process.wait(timeout=3)
                candidate.stop()
                record("stop", node=holder, fault="replica_and_lookup_candidate",
                       initiator=a, target=b, rpc_issued=issued)
                result = origin.receive()
                record("lookup", phase="candidate_stopped_during_lookup", initiator=a, target=b,
                       response=result, duration_ns=time.monotonic_ns() - before)
                return holder, bool(issued and result["success"] and ids[holder] in (result["timeouts_hex"] or []))
            finally:
                if candidate.process.poll() is None:
                    candidate.process.send_signal(signal.SIGCONT)
    holder = holders[0]
    peers[holder].stop()
    record("stop", node=holder, fault="replica", rpc_issued=False, examined_holders=holders)
    return holder, False


def tunnel_log_event(log, message, tunnel, after, message_id=None):
    with log.open() as stream:
        for line in stream:
            try:
                row = json.loads(line)
            except json.JSONDecodeError:
                continue
            if (row.get("msg") != message or row.get("tunnel_id") != tunnel
                    or message_id and row.get("message_id") != message_id):
                continue
            stamp = row["time"]
            parsed = datetime.fromisoformat(stamp)
            fractional = re.search(r"\.(\d+)", stamp)
            ns = int(parsed.replace(microsecond=0).timestamp()) * 10**9
            if fractional:
                ns += int(fractional[1].ljust(9, "0"))
            if ns >= after:
                return ns
    return None


def run_tunnel(request, record, peers, ids, live, repeat, directory):
    nodes = sorted(live)
    origin, destination = nodes[0], nodes[-1]
    target = ids[destination]
    request(destination, "put")
    built = request(origin, "build", target=target)
    stats = dict(tunnel_built="tunnel_id" in built, pool_size=0, warm_messages=0,
                 tunnel_recovered=False, verified_files=0)
    if not stats["tunnel_built"]:
        return stats

    first = request(origin, "send", target=target, message=f"cold-{repeat}")
    if "message_id" not in first:
        return stats
    request(origin, "send", target=target, message="COURSEWORK-PLAINTEXT-PROBE-314159")
    routes = request(origin, "routes", target=target)
    stats["pool_size"] = len(routes)
    deliveries = [request(origin, "send", target=target, message=f"warm-{repeat}-{i}")
                  for i in range(30)]
    stats["warm_messages"] = sum("message_id" in item for item in deliveries)
    for size in (64 * 1024, 512 * 1024):
        fixture = directory / f"file-{size}.bin"
        fixture.write_bytes(random.Random(repeat + size).randbytes(size))
        result = request(origin, "file", target=target, path=str(fixture))
        received = directory / "state" / destination / "received" / f"{result.get('file_id')}-{fixture.name}"
        expected = hashlib.sha256(fixture.read_bytes()).hexdigest()
        measured = hashlib.sha256(received.read_bytes()).hexdigest() if received.exists() else None
        verified = measured == expected and result.get("bytes") == size
        stats["verified_files"] += verified
        record("file_verification", verified=verified, bytes=size, expected_sha256=expected,
               received_sha256=measured, duration_ns=result.get("duration_ns"), file_id=result.get("file_id"))

    active = deliveries[-1].get("tunnel_id")
    routes = request(origin, "routes", target=target)
    if not active or active not in routes:
        return stats

    by_id = {node_id: label for label, node_id in ids.items()}
    relay = by_id[routes[active][0]]
    stop_start_ns = time.time_ns()
    peers[relay].stop()
    fault_utc_ns = time.time_ns()
    record("stop", node=relay, fault="relay", tunnel_id=active, route=routes[active],
           stop_started_utc_ns=stop_start_ns, stop_confirmed_utc_ns=fault_utc_ns)
    deadline = time.monotonic() + 18
    detected = None
    while time.monotonic() < deadline:
        detected = tunnel_log_event(peers[origin].log, "tunnel failure detected", active, fault_utc_ns)
        if detected:
            record("failure_detected", duration_ns=detected - fault_utc_ns, tunnel_id=active,
                   fault_utc_ns=fault_utc_ns, node_utc_ns=detected)
            break
        time.sleep(0.025)
    for attempt in range(8):
        delivery = request(origin, "send", target=target, message=f"recovery-{repeat}-{attempt}")
        if "message_id" in delivery:
            current = request(origin, "routes", target=target)
            route = current.get(delivery["tunnel_id"], [])
            received = request(destination, "incoming")
            stats["tunnel_recovered"] = (
                len(set(route)) >= 3 and ids[relay] not in route and delivery["tunnel_id"] != active
                and any(item.get("message_id", item.get("MessageID")) == delivery["message_id"]
                        for item in received)
            )
            if stats["tunnel_recovered"]:
                mid = delivery["message_id"]
                selected = tunnel_log_event(peers[origin].log, "automatic route selected",
                                            delivery["tunnel_id"], fault_utc_ns, mid)
                acked = tunnel_log_event(peers[origin].log, "automatic route acknowledged",
                                         delivery["tunnel_id"], fault_utc_ns, mid)
                if detected and selected and acked and fault_utc_ns <= detected <= selected <= acked:
                    record("route_switched", duration_ns=selected - detected,
                           tunnel_id=delivery["tunnel_id"], node_utc_ns=selected)
                    record("recovery", duration_ns=acked - fault_utc_ns, route=route,
                           tunnel_id=delivery["tunnel_id"], node_utc_ns=acked, verified=True)
                else:
                    stats["tunnel_recovered"] = False
                    record("telemetry_incomplete", fault=fault_utc_ns, detected=detected,
                           selected=selected, acknowledged=acked)
                break
        time.sleep(0.5)
    request(origin, "profiles")
    return stats


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--binary", type=Path, default=Path("bin/node"))
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument("--first-repeat", type=int, default=1)
    parser.add_argument("--lookups", type=int, default=30)
    parser.add_argument("--window", type=float, default=1)
    parser.add_argument("--identity-source", type=Path)
    parser.add_argument("--namespaces", type=int, nargs=2)
    parser.add_argument("--underlay", default="loopback")
    parser.add_argument("--relay-selection", choices=["rating", "random"], default="rating")
    parser.add_argument("--seed", type=int, default=20261206)
    parser.add_argument("--topologies", nargs="+", default=["star", "ring", "tree", "multi-seed"],
                        choices=["star", "ring", "tree", "multi-seed"])
    args = parser.parse_args()
    if min(args.repeats, args.first_repeat, args.lookups) < 1 or args.window <= 0:
        parser.error("repeats, lookups and stability window must be positive")
    args.binary = args.binary.resolve()
    args.binary_sha256 = hashlib.sha256(args.binary.read_bytes()).hexdigest()
    args.source_info = source_info()
    args.output.mkdir(parents=True, exist_ok=args.first_repeat > 1)
    passed = [run(args, topology, repeat)
              for repeat in range(args.first_repeat, args.first_repeat + args.repeats) for topology in args.topologies]
    return 0 if all(passed) else 1


if __name__ == "__main__":
    raise SystemExit(main())
