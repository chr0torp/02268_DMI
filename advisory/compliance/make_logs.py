import json
import sys
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta, timezone
from pathlib import Path

HERE = Path(__file__).resolve().parent
LOG_DIR = HERE.parent / "logging_service" / "logs"

RESEARCH_LANE = {"Perform targeted analysis", "Summarise preliminary results"}

ADVICE_START = [
    "Advice request received",
    "Assess request",
    "Propose scope and deadline",
    "Scope & deadline confirmed",
]
RESEARCH_START = [
    "Research project funded",
    "Conduct scientific research",
    "Forecast climate trends",
    "Write manuscript",
]

VIOLATIONS = {
    "advisory": [
        ("A1 decided without assessment",
         ["Advice request received", "Propose scope and deadline"]),
        ("A2 declined after scope was proposed",
         ["Advice request received", "Assess request", "Propose scope and deadline",
          "Request declined / referred"]),
        ("A3 analysis before scope was confirmed",
         ["Advice request received", "Assess request", "Propose scope and deadline",
          "Perform targeted analysis"]),
        ("A4 advice sent without quality check",
         ADVICE_START + ["Prepare advice", "Advice sent"]),
        ("A4 advice changed after sign-off",
         ADVICE_START + ["Prepare advice", "Quality-check and sign off", "Prepare advice",
                         "Advice sent"]),
        ("A5 agreed advice never sent",
         ADVICE_START + ["Prepare advice", "Quality-check and sign off"]),
        ("A6 advice sent twice",
         ADVICE_START + ["Prepare advice", "Quality-check and sign off", "Advice sent",
                         "Advice sent"]),
    ],
    "research": [
        ("R1 research without funding",
         ["Conduct scientific research"]),
        ("R2 manuscript before forecasts",
         ["Research project funded", "Conduct scientific research", "Write manuscript"]),
        ("R3 submitted manuscript never reviewed",
         RESEARCH_START + ["Submit manuscript to journal"]),
        ("R4 added to knowledge base without peer review",
         RESEARCH_START + ["Add published paper to knowledge base"]),
        ("R4 revised manuscript added without new review",
         RESEARCH_START + ["Submit manuscript to journal", "Review decision received",
                           "Revise manuscript or choose new journal",
                           "Submit manuscript to journal",
                           "Add published paper to knowledge base"]),
        ("R5 revised manuscript never resubmitted",
         RESEARCH_START + ["Submit manuscript to journal", "Review decision received",
                           "Revise manuscript or choose new journal"]),
        ("R6 revised after acceptance",
         RESEARCH_START + ["Submit manuscript to journal", "Review decision received",
                           "Add published paper to knowledge base",
                           "Revise manuscript or choose new journal"]),
    ],
}


def lane(label):
    return "Research" if label in RESEARCH_LANE else None


def build_xes(traces, xes_file):
    """traces: list of (case id, [(label, timestamp, lane, payload)])."""
    root = ET.Element(
        "log",
        {"xes.version": "2.0", "xes.features": "nested-attributes", "openxes.version": "1.0RC7"},
    )
    for prefix in ("concept", "time", "org"):
        ET.SubElement(root, "extension", {
            "name": prefix, "prefix": prefix, "uri": f"http://www.xes-standard.org/{prefix}.xesext",
        })
    global_trace = ET.SubElement(root, "global", {"scope": "trace"})
    ET.SubElement(global_trace, "string", {"key": "concept:name", "value": "name"})
    global_event = ET.SubElement(root, "global", {"scope": "event"})
    ET.SubElement(global_event, "string", {"key": "concept:name", "value": "name"})
    ET.SubElement(global_event, "date", {"key": "time:timestamp", "value": "2024-01-01T00:00:00.000+00:00"})
    ET.SubElement(global_event, "string", {"key": "org:resource", "value": "resource"})
    ET.SubElement(root, "classifier", {"name": "Event Name", "keys": "concept:name"})

    for case_id, events in traces:
        trace = ET.SubElement(root, "trace")
        ET.SubElement(trace, "string", {"key": "concept:name", "value": case_id})
        for label, timestamp, role, payload in events:
            event_el = ET.SubElement(trace, "event")
            ET.SubElement(event_el, "string", {"key": "concept:name", "value": label})
            ET.SubElement(event_el, "date", {"key": "time:timestamp", "value": timestamp})
            ET.SubElement(event_el, "string", {"key": "org:resource", "value": role})
            ET.SubElement(event_el, "string", {"key": "role", "value": role})
            for key, value in (payload or {}).items():
                if value is not None:
                    ET.SubElement(event_el, "string", {"key": f"payload:{key}", "value": str(value)})

    ET.indent(root)
    ET.ElementTree(root).write(xes_file, encoding="utf-8", xml_declaration=True)


def run_traces(store):
    grouped = {}
    for e in json.loads(store.read_text(encoding="utf-8")):
        grouped.setdefault(e["case_id"], []).append(
            (e["event"], e["timestamp"], e["role"], e.get("payload")))
    return list(grouped.items())


def violation_traces(process):
    default_lane = "Advisory" if process == "advisory" else "Research"
    start = datetime(2026, 12, 1, 10, 0, tzinfo=timezone.utc)
    traces = []
    for n, (name, labels) in enumerate(VIOLATIONS[process]):
        events = [(label, (start + timedelta(hours=n, minutes=k)).isoformat(),
                   lane(label) or default_lane, None) for k, label in enumerate(labels)]
        traces.append((name, events))
    return traces


def main():
    if len(sys.argv) > 1:
        run_id = sys.argv[1]
    else:
        runs = sorted(p.name.split("_advisory_")[0] for p in LOG_DIR.glob("*_advisory_events.json"))
        if not runs:
            sys.exit(f"No run found in {LOG_DIR}")
        run_id = runs[-1]

    for process in ("advisory", "research"):
        store = LOG_DIR / f"{run_id}_{process}_events.json"
        traces = run_traces(store)
        build_xes(traces, HERE / f"{process}_log.xes")
        build_xes(violation_traces(process), HERE / f"{process}_violations.xes")
        print(f"{process}: {len(traces)} traces from run {run_id}, "
              f"{len(VIOLATIONS[process])} violation traces")


if __name__ == "__main__":
    main()
