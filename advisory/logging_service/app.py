"""Logging service for the advisory stack.

Receives every completed step from Siddhi and writes one JSON event store and
one XES log per process (advisory, research, klimastatus), so each log can be
loaded into a process-mining tool on its own. The lane that did the step is
stored as org:resource.
"""

import json
import threading
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from pathlib import Path

from flask import Flask, jsonify, request
from waitress import serve

app = Flask(__name__)

LOG_DIR = Path("/logs")
XES_DIR = Path("/XES")
LOG_DIR.mkdir(parents=True, exist_ok=True)
XES_DIR.mkdir(parents=True, exist_ok=True)

RUN_ID = datetime.now(timezone.utc).strftime("%y%m%d_%H%M%S")

# Flask handles requests in parallel threads. Without this lock, two events
# arriving together both read the file, and the second write drops the first.
write_lock = threading.Lock()


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def normalize_event_payload(data):
    event_data = data.get("event") if isinstance(data.get("event"), dict) else data

    payload = {}
    raw_payload = event_data.get("payload")
    if isinstance(raw_payload, str):
        try:
            payload = json.loads(raw_payload)
        except (TypeError, ValueError):
            payload = {"raw": raw_payload}
    elif isinstance(raw_payload, dict):
        payload = raw_payload.copy()

    return {
        "case_id": str(event_data.get("id")),
        "process": str(event_data.get("process") or "unknown"),
        "event": str(event_data.get("event") or "unknown"),
        "timestamp": str(event_data.get("timestamp") or utc_now_iso()),
        "role": str(event_data.get("role") or "system"),
        "payload": payload,
    }


def build_xes(events, xes_file):
    root = ET.Element(
        "log",
        {"xes.version": "2.0", "xes.features": "nested-attributes", "openxes.version": "1.0RC7"},
    )
    for name, prefix in (("concept", "concept"), ("time", "time"), ("org", "org")):
        ET.SubElement(root, "extension", {
            "name": name, "prefix": prefix, "uri": f"http://www.xes-standard.org/{prefix}.xesext",
        })

    global_trace = ET.SubElement(root, "global", {"scope": "trace"})
    ET.SubElement(global_trace, "string", {"key": "concept:name", "value": "name"})

    global_event = ET.SubElement(root, "global", {"scope": "event"})
    ET.SubElement(global_event, "string", {"key": "concept:name", "value": "name"})
    ET.SubElement(global_event, "date", {"key": "time:timestamp", "value": "2024-01-01T00:00:00.000+00:00"})
    ET.SubElement(global_event, "string", {"key": "org:resource", "value": "resource"})

    ET.SubElement(root, "classifier", {"name": "Event Name", "keys": "concept:name"})

    grouped = {}
    for event in events:
        grouped.setdefault(event.get("case_id", "UNKNOWN_CASE"), []).append(event)

    for case_id, case_events in grouped.items():
        trace = ET.SubElement(root, "trace")
        ET.SubElement(trace, "string", {"key": "concept:name", "value": str(case_id)})

        for event in case_events:
            event_el = ET.SubElement(trace, "event")
            ET.SubElement(event_el, "string", {"key": "concept:name", "value": event["event"]})
            ET.SubElement(event_el, "date", {"key": "time:timestamp", "value": event["timestamp"]})
            ET.SubElement(event_el, "string", {"key": "org:resource", "value": event["role"]})
            for key, value in (event.get("payload") or {}).items():
                if value is not None:
                    ET.SubElement(event_el, "string", {"key": f"payload:{key}", "value": str(value)})

    ET.indent(root)
    ET.ElementTree(root).write(xes_file, encoding="utf-8", xml_declaration=True)


def append_event(event):
    process = event["process"]
    store = LOG_DIR / f"{RUN_ID}_{process}_events.json"
    xes_file = XES_DIR / f"{RUN_ID}_{process}_log.xes"
    try:
        events = json.loads(store.read_text(encoding="utf-8")) if store.exists() else []
    except (json.JSONDecodeError, OSError):
        events = []

    events.append(event)
    store.write_text(json.dumps(events, indent=2), encoding="utf-8")
    build_xes(events, xes_file)
    print(f"[XES] {process}: event={event['event']} case_id={event['case_id']}", flush=True)


@app.route("/log", methods=["POST"])
def log_event():
    data = request.get_json(silent=True) or {}
    if not data:
        return jsonify({"status": "invalid", "message": "No JSON payload received"}), 400
    with write_lock:
        append_event(normalize_event_payload(data))
    return jsonify({"status": "logged"}), 200


if __name__ == "__main__":
    # Siddhi's HTTP sink keeps connections open and reuses them. Flask's dev
    # server sometimes closes them without answering, and Siddhi then drops
    # events while it reconnects, so the log misses steps. waitress handles
    # keep-alive connections properly.
    serve(app, host="0.0.0.0", port=5010, threads=8)
