#!/usr/bin/env python3
"""Check a tcpdump listing and confirmed delivery of the exact control marker."""
import argparse
import json
from pathlib import Path
import re


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    root = args.output
    marker = "COURSEWORK-PLAINTEXT-PROBE-314159"
    packets = (root / "pcap-packets.txt").read_text().splitlines()
    lengths = [int(match[1]) for line in packets if (match := re.search(r"\blength (\d+)$", line))]
    if not packets or len(lengths) != len(packets):
        raise SystemExit("The capture listing has missing TCP payload lengths")
    with (root / "unrestricted/star-01/events.jsonl").open() as stream:
        events = list(map(json.loads, stream))
    sent = next((event for event in events if event.get("request", {}).get("message") == marker), {})
    message_id = sent.get("response", {}).get("message_id")
    received = bool(message_id and any(
        item["message_id"] == message_id and not item["duplicate"]
        for event in events if event["event"] == "incoming" for item in (event["response"] or [])
    ))
    visible = marker.encode() in (root / "control.pcap").read_bytes()
    summary = dict(packet_count=len(packets), tcp_payload_bytes=sum(lengths), message_id=message_id,
                   receiver_confirmed=received, marker_visible=visible)
    (root / "capture-summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    return int(visible or not received)


if __name__ == "__main__":
    raise SystemExit(main())
