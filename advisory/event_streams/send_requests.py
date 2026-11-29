"""Play the ministry and the scientific journal by sending events to Siddhi.

One step at a time:
    python send_requests.py request REQ-001 sea_level_rise
    python send_requests.py request REQ-002 urban_heat --deadline PT10S --analysis 20
    python send_requests.py confirm REQ-001
    python send_requests.py research RP-001 drought --title "Drought trends in Denmark"
    python send_requests.py review RP-001 revise        # accepted | revise | rejected

The whole story (takes about a minute):
    python send_requests.py demo

Watch the processes in Operate: http://localhost:8081/operate
Refused commands show up as "ADVISORY PROBLEM" in the siddhi runtime logs.
"""

import argparse
import json
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

SIDDHI_URL = "http://localhost:7071/advisory"
MINISTRY = "Ministry of Climate, Energy and Utilities"


def send(body):
    request = Request(
        SIDDHI_URL,
        data=json.dumps(body).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urlopen(request, timeout=10) as response:
            print(f"  sent {body}  [HTTP {response.status}]")
    except (HTTPError, URLError, TimeoutError) as error:
        raise SystemExit(f"Could not reach Siddhi at {SIDDHI_URL}: {error}")


def request_advice(request_id, topic, deadline="PT60S", analysis=3, question=""):
    send({
        "action": "RequestAdvice",
        "requestId": request_id,
        "requester": MINISTRY,
        "topic": topic,
        "question": question or f"What should we expect for {topic.replace('_', ' ')}?",
        "deadline": deadline,
        "analysisSeconds": analysis,
    })


def confirm(request_id):
    send({"action": "ConfirmScope", "requestId": request_id})


def start_research(project_id, topic, title=""):
    send({"action": "StartResearch", "projectId": project_id, "topic": topic,
          "title": title or f"Research on {topic.replace('_', ' ')}"})


def review(project_id, decision):
    send({"action": "ReviewDecision", "projectId": project_id, "decision": decision})


def step(text, seconds=0):
    print(f"\n== {text}")
    if seconds:
        time.sleep(seconds)


def demo():
    step("1. Topic DMI already knows about -> advice straight from existing knowledge")
    request_advice("REQ-001", "sea_level_rise")
    step("   ministry confirms scope and deadline", 4)
    confirm("REQ-001")

    step("2. Topic outside DMI's mandate -> request declined / referred", 4)
    request_advice("REQ-002", "energy_prices")

    step("3. New topic -> targeted analysis finishes before the 60 s deadline", 4)
    request_advice("REQ-003", "urban_heat", deadline="PT60S", analysis=3)
    step("   ministry confirms", 4)
    confirm("REQ-003")

    step("4. Same topic, tight deadline -> timer cuts the analysis short,\n"
         "   preliminary results, quality check sends it back for caveats", 8)
    request_advice("REQ-004", "urban_heat", deadline="PT10S", analysis=30)
    step("   ministry confirms", 4)
    confirm("REQ-004")

    step("   ...waiting for the 10 s deadline. Second urban_heat gap within an hour:\n"
         "   Siddhi starts research project 'urban_heat' by itself", 16)

    step("5. Journal asks for revisions, then accepts the resubmitted paper")
    review("urban_heat", "revise")
    step("   ...", 5)
    review("urban_heat", "accepted")

    step("6. urban_heat is now in the knowledge base -> advice without new analysis", 5)
    request_advice("REQ-005", "urban_heat")
    step("   ministry confirms", 4)
    confirm("REQ-005")

    step("Done. Operate: http://localhost:8081/operate  |  XES logs: advisory/logging_service/XES\n"
         "   The first Klimastatus report is compiled about 2 minutes after startup.")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)

    p = commands.add_parser("request", help="a ministry asks DMI for advice")
    p.add_argument("request_id")
    p.add_argument("topic", help="e.g. sea_level_rise, urban_heat, drought, energy_prices")
    p.add_argument("--deadline", default="PT60S", help="ISO 8601 duration, e.g. PT60S")
    p.add_argument("--analysis", type=int, default=3, help="seconds a targeted analysis takes")

    p = commands.add_parser("confirm", help="the ministry confirms DMI's scope and deadline")
    p.add_argument("request_id")

    p = commands.add_parser("research", help="a funded research project starts")
    p.add_argument("project_id")
    p.add_argument("topic")
    p.add_argument("--title", default="")

    p = commands.add_parser("review", help="the journal's peer-review decision")
    p.add_argument("project_id")
    p.add_argument("decision", choices=["accepted", "revise", "rejected"])

    commands.add_parser("demo", help="run the whole story")

    args = parser.parse_args()
    if args.command == "request":
        request_advice(args.request_id, args.topic, args.deadline, args.analysis)
    elif args.command == "confirm":
        confirm(args.request_id)
    elif args.command == "research":
        start_research(args.project_id, args.topic, args.title)
    elif args.command == "review":
        review(args.project_id, args.decision)
    else:
        demo()


if __name__ == "__main__":
    main()
