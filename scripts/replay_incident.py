#!/usr/bin/env python3
"""Render a recorded relay failure as a self-contained HTML timeline."""

import argparse
from datetime import datetime
from html import escape
import json
import os
from pathlib import Path
import re
from urllib.parse import quote


def read_rows(path, skipped=None):
    with path.open(encoding="utf-8") as stream:
        for number, line in enumerate(stream, 1):
            try:
                row = json.loads(line)
            except json.JSONDecodeError as err:
                if skipped is not None:
                    skipped.append((path, number))
                    continue
                raise ValueError(f"{path}:{number}: {err.msg}") from err
            if isinstance(row, dict):
                yield path, number, row


def utc_ns(stamp):
    parsed = datetime.fromisoformat(stamp)
    fraction = re.search(r"\.(\d+)", stamp)
    return int(parsed.replace(microsecond=0).timestamp()) * 10**9 + (
        int(fraction[1][:9].ljust(9, "0")) if fraction else 0
    )


def event_source(logs, message, item):
    if item is None:
        return None
    event = item[2]
    return next((row for row in logs
                 if row[2].get("msg") == message
                 and row[2].get("tunnel_id") == event.get("tunnel_id")
                 and row[2].get("time")
                 and utc_ns(row[2]["time"]) == event.get("node_utc_ns")), None)


def evidence(item, root):
    if item is None:
        return ""
    path, line, row = item
    return (
        f"<details><summary>{escape(str(path.relative_to(root)))} · строка {line}</summary>"
        f"<pre>{escape(json.dumps(row, ensure_ascii=False, indent=2))}</pre></details>"
    )


def milliseconds(nanos):
    if nanos is None or nanos < 0:
        return "—"
    return f"{nanos / 1e6:.3f} мс"


def render(run, output, capture, incident):
    events = list(read_rows(run / "events.jsonl"))
    stops = [i for i, (_, _, e) in enumerate(events)
             if e.get("event") == "stop" and e.get("fault") == "relay"]
    if incident < 1 or incident > len(stops):
        raise ValueError(f"Отказов ретранслятора в журнале: {len(stops)}. Запрошен номер {incident}.")
    index = stops[incident - 1]
    stop = events[index]
    following = events[index + 1:stops[incident] if incident < len(stops) else len(events)]
    old_id = stop[2]["tunnel_id"]
    detected = next((r for r in following if r[2].get("event") == "failure_detected"
                     and r[2].get("tunnel_id") == old_id), None)
    recovered = next((r for r in following if r[2].get("event") == "recovery"
                      and r[2].get("verified")), None)
    new_id = recovered[2].get("tunnel_id") if recovered else None
    selection = next((r for r in following if r[2].get("event") == "route_switched"
                      and (new_id is None or r[2].get("tunnel_id") == new_id)), None)
    skipped = []
    logs = [entry for path in sorted((run / "logs").glob("*.jsonl"))
            for entry in read_rows(path, skipped)]
    detection_log = event_source(logs, "tunnel failure detected", detected)
    choice_log = event_source(logs, "automatic route selected", selection)
    ack_log = event_source(logs, "automatic route acknowledged", recovered)
    message_id = ack_log[2].get("message_id") if ack_log else None
    sent = next((r for r in following if message_id and r[2].get("event") == "send"
                 and (r[2].get("response") or {}).get("message_id") == message_id), None)
    incoming = next((r for r in following if message_id and r[2].get("event") == "incoming"
                     and isinstance(r[2].get("response"), list)
                     and any(item.get("message_id") == message_id and not item.get("duplicate")
                             for item in r[2]["response"])), None)
    labels = {r[2]["node_id"]: r[2]["node"] for r in events if r[2].get("event") == "started"}
    source = sent[2]["node"] if sent else "инициатор"
    dest = incoming[2]["node"] if incoming else "получатель"
    failed = stop[2]["node"]
    old_route = stop[2].get("route") or []
    new_route = (recovered[2].get("route") or []) if recovered else []
    if not new_route and selection:
        new_route = selection[2].get("route") or []
    if not new_route and choice_log:
        # A selected route may be recorded in a later routes snapshot.
        selected_id = selection[2]["tunnel_id"]
        new_route = next((r[2]["response"][selected_id] for r in following
                          if r[2].get("event") == "routes"
                          and selected_id in (r[2].get("response") or {})), [])

    def route(nodes):
        if not nodes:
            return "<p>Маршрут отсутствует в журнале.</p>"
        parts = [f"<b>{escape(source)}</b>"]
        for node in nodes:
            label = labels.get(node, node[:12])
            kind = ' class="failed"' if label == failed else ""
            parts.append(f'<b{kind} title="{escape(node)}">{escape(label)}</b>')
        parts.append(f"<b>{escape(dest)}</b>")
        return '<p class="route">' + " → ".join(parts) + "</p>"

    # Older runs explicitly measured a managed backup probe. Show the
    # original record, but do not label it an automatic selection.
    automated = choice_log is not None
    clock_start = stop[2].get("stop_confirmed_utc_ns")
    timeline = [
        ("Остановка ретранслятора", stop, None, "Оркестратор подтвердил выход процесса."),
        ("Переход в DEGRADED", detected, detection_log, "Инициатор обнаружил отказ старого туннеля."),
        ("Выбор нового маршрута", selection, choice_log,
         "Выбор подтверждён журналом узла." if automated else "Автоматический выбор не подтверждён журналом узла."),
        ("Доставка подтверждена", recovered, ack_log,
         f"Прикладной ACK · message_id {message_id}" if message_id else "ID подтверждённого сообщения недоступен."),
    ]
    cards = []
    for title, event, log, note in timeline:
        elapsed = None
        if event and clock_start is not None:
            stamp = event[2].get("node_utc_ns")
            if event is stop:
                elapsed = 0
            elif stamp is not None:
                elapsed = stamp - clock_start
        if event is None:
            note = "Событие отсутствует в записи этого инцидента."
        supporting = [event, log]
        if event is recovered and recovered is not None:
            supporting.extend([sent, incoming])
        cards.append(f'<li><h2>{escape(title)} <small>{milliseconds(elapsed)}</small></h2>'
                     f'<p>{escape(note)}</p>'
                     + "".join(evidence(r, run) for r in supporting if r) + "</li>")
    intervals = []
    for label, item, usable in (
        ("До обнаружения", detected, detection_log),
        ("От обнаружения до автоматического выбора", selection, choice_log),
        ("От отказа до прикладного ACK", recovered, ack_log),
    ):
        duration = item[2].get("duration_ns") if item and usable else None
        intervals.append(f"<div><dt>{escape(label)}</dt><dd>{milliseconds(duration)}</dd></div>")
    capture_link = ""
    if capture:
        relative = os.path.relpath(capture, output.parent)
        capture_link = (f'<p><a href="{escape(quote(relative))}">Открыть pcap отдельно</a>. '
                        'В Wireshark можно проверить TCP-обмен на захваченном участке.</p>')
    log_note = f"<p>Неполные строки журналов узлов пропущены: {len(skipped)}.</p>" if skipped else ""
    return f"""<!doctype html>
<html lang="ru"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Разбор отказа туннеля</title>
<style>
body {{ max-width: 56rem; margin: 2rem auto; padding: 0 1rem; font: 1rem/1.5 system-ui,sans-serif; color:#172638; background:#f5f7fa; }}
h2 {{ font-size:1.1rem; margin:0; }} small {{ font-weight:normal; color:#345572; margin-left:.5rem; }}
ol {{ padding-left:1.7rem; }} li, dl > div {{ background:#fff; padding:.8rem 1rem; margin:.5rem 0; border:1px solid #d5dfe8; border-radius:.4rem; }}
dl {{ display:grid; grid-template-columns:repeat(auto-fit,minmax(13rem,1fr)); gap:.5rem; }}
dd {{ margin:0; font-size:1.3rem; font-weight:bold; }} .route {{ line-height:2.4; }}
.route b {{ white-space:nowrap; background:#e6edf4; padding:.25rem .4rem; border-radius:.3rem; }}
.route .failed {{ color:#8a231e; background:#fce0db; }} summary {{ cursor:pointer; color:#185780; }}
pre {{ overflow:auto; white-space:pre-wrap; overflow-wrap:anywhere; background:#f1f4f7; padding:.6rem; }}
</style>
<main><h1>Разбор отказа туннеля</h1>
<p>Прогон {escape(run.name)}, инцидент {incident}. Остановлен {escape(failed)}.
Отсчёт ведётся от подтверждённого выхода процесса.</p>
<h2>До отказа</h2>{route(old_route)}
<h2>После отказа</h2>{route(new_route)}
<dl>{''.join(intervals)}</dl>
<ol>{''.join(cards)}</ol>
{capture_link}{log_note}</main></html>
"""


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run", type=Path, help="каталог одного прогона с events.jsonl")
    parser.add_argument("output", type=Path, help="путь к HTML-отчёту")
    parser.add_argument("--pcap", type=Path, help="необязательный захват того же прогона")
    parser.add_argument("--incident", type=int, default=1, help="номер отказа ретранслятора, начиная с 1")
    args = parser.parse_args()
    try:
        if args.pcap and not args.pcap.is_file():
            raise ValueError(f"Файл захвата не найден: {args.pcap}")
        html = render(args.run, args.output, args.pcap, args.incident)
        args.output.parent.mkdir(parents=True, exist_ok=True)
        with args.output.open("x", encoding="utf-8") as stream:
            stream.write(html)
    except (OSError, ValueError) as err:
        parser.exit(1, f"{err}\n")


if __name__ == "__main__":
    main()
