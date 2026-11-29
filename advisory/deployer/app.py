"""Communication service for the advisory stack.

Deploys advisory.bpmn and research.bpmn to Zeebe, receives commands from Siddhi
over HTTP, and runs the job workers for the service tasks, send tasks and
message end events. Every step reports back to Siddhi (/middleman), which
forwards it to the logging service (JSON + XES).

Event names in the callbacks are the BPMN element names, so the XES log can be
checked against the models.
"""

import asyncio
import json
import os
import re
import threading
from datetime import datetime, timezone

import grpc
import requests
from flask import Flask, jsonify, request
from pyzeebe import Job, ZeebeClient, ZeebeWorker
from waitress import serve

ZEEBE_ADDRESS = os.getenv("ZEEBE_ADDRESS", "zeebe:26500")
BPMN_FILES = [
    os.getenv("BPMN_FILE1", "/bpmn/advisory.bpmn"),
    os.getenv("BPMN_FILE2", "/bpmn/research.bpmn"),
]
SIDDHI_CALLBACK_URL = os.getenv("SIDDHI_CALLBACK_URL", "http://siddhi:7072/middleman")

# How long Zeebe keeps a published message if nothing is waiting for it yet
MESSAGE_TTL_MS = 60_000

# Topics DMI advises on as the government's climate-science adviser.
# Anything else (e.g. energy prices) is declined or referred.
MANDATE_TOPICS = {
    "sea_level_rise",
    "extreme_rain",
    "storm_surge",
    "temperature",
    "urban_heat",
    "drought",
    "arctic_ice",
    "wind_climate",
}

# Stands in for the "Climate knowledge base" data store. The research process
# adds a topic when a paper on it is accepted. Kept in memory, so it resets
# when the container restarts.
KNOWLEDGE_BASE = {
    "sea_level_rise": "Klimaatlas sea-level projections and IPCC AR6",
    "extreme_rain": "Klimaatlas extreme precipitation statistics",
    "storm_surge": "Storm surge return periods for Danish coasts",
    "temperature": "Danish temperature record since 1874",
}

REVIEW_DECISIONS = {"accepted", "revise", "rejected"}


app = Flask(__name__)
client = None
worker = None
event_loop = None


def now_iso():
    return datetime.now(timezone.utc).isoformat()


def read_body():
    """Siddhi wraps the data like {"event": {...}}, so unwrap it if needed."""
    data = request.get_json(force=True) or {}
    return data.get("event") if isinstance(data.get("event"), dict) else data


def callback(case_id, process, event, role, topic="", payload=None, error=""):
    """Tell Siddhi that a step happened (Siddhi forwards it to the logging service)."""
    body = {
        "id": str(case_id),
        "process": process,
        "event": event,
        "topic": topic or "",
        "timestamp": now_iso(),
        "role": role,
        "payload": json.dumps(payload or {}),
        "error": error,
    }
    print(f"[Callback] {process} {case_id}: {event}", flush=True)
    response = requests.post(SIDDHI_CALLBACK_URL, json=body, timeout=30)
    response.raise_for_status()


async def report(*args, **kwargs):
    await asyncio.to_thread(callback, *args, **kwargs)


def run_async(coroutine):
    if event_loop is None:
        raise RuntimeError("Communication service is not ready")
    future = asyncio.run_coroutine_threadsafe(coroutine, event_loop)
    return future.result(timeout=30)


async def publish_message(name, correlation_key, variables):
    await client.publish_message(
        name, str(correlation_key), variables, time_to_live_in_milliseconds=MESSAGE_TTL_MS
    )


def duration_seconds(iso_duration):
    """'PT1M30S' -> 90. Unknown formats count as 'no deadline'."""
    match = re.fullmatch(r"PT(?:(\d+)H)?(?:(\d+)M)?(?:(\d+)S)?", str(iso_duration or ""))
    if not match or not any(match.groups()):
        return float("inf")
    hours, minutes, seconds = (int(part or 0) for part in match.groups())
    return hours * 3600 + minutes * 60 + seconds


def pretty(topic):
    return str(topic or "").replace("_", " ")


################# HTTP ENDPOINTS (called by Siddhi) #########################


@app.post("/advice_request")
def receive_advice_request():
    """A ministry asks for advice: start Process_advisory via its message start event."""
    try:
        data = read_body()
        request_id = str(data["requestId"])
        variables = {
            "requestId": request_id,
            "requester": data.get("requester") or "Ministry",
            "topic": data.get("topic") or "",
            "question": data.get("question") or "",
            "deadline": data.get("deadline") or "PT60S",
            "analysisSeconds": int(data.get("analysisSeconds") or 3),
            "revision": 0,
        }
        callback(request_id, "advisory", "Advice request received", "Advisory",
                 variables["topic"], variables)
        run_async(publish_message("msg_advice_request", request_id, variables))
        return jsonify({"status": "success", "requestId": request_id}), 200
    except Exception as error:
        print(f"Error starting advice request: {error}", flush=True)
        return jsonify({"status": "error", "message": str(error)}), 500


@app.post("/scope_confirmed")
def receive_scope_confirmation():
    """The ministry confirms scope and deadline: correlate on requestId."""
    try:
        data = read_body()
        request_id = str(data["requestId"])
        callback(request_id, "advisory", "Scope & deadline confirmed", "Advisory")
        run_async(publish_message("msg_scope_confirmed", request_id, {"scopeConfirmed": True}))
        return jsonify({"status": "success", "requestId": request_id}), 200
    except Exception as error:
        print(f"Error confirming scope: {error}", flush=True)
        return jsonify({"status": "error", "message": str(error)}), 500


@app.post("/research_project")
def receive_research_project():
    """A funded research project starts: Process_research has a plain start event."""
    try:
        data = read_body()
        project_id = str(data["projectId"])
        variables = {
            "projectId": project_id,
            "topic": data.get("topic") or "",
            "title": data.get("title") or f"Research on {pretty(data.get('topic'))}",
            "submissions": 0,
        }
        callback(project_id, "research", "Research project funded", "Research",
                 variables["topic"], variables)
        key = run_async(client.run_process("Process_research", variables=variables))
        return jsonify({"status": "success", "projectId": project_id, "process_instance_key": key}), 200
    except Exception as error:
        print(f"Error starting research project: {error}", flush=True)
        return jsonify({"status": "error", "message": str(error)}), 500


@app.post("/review_decision")
def receive_review_decision():
    """The journal's peer-review decision: correlate on projectId."""
    try:
        data = read_body()
        project_id = str(data["projectId"])
        decision = str(data.get("decision") or "").lower()
        if decision not in REVIEW_DECISIONS:
            raise ValueError(f"decision must be one of {sorted(REVIEW_DECISIONS)}")
        callback(project_id, "research", "Review decision received", "Research",
                 payload={"decision": decision})
        run_async(publish_message("msg_review_decision", project_id, {"decision": decision}))
        return jsonify({"status": "success", "projectId": project_id, "decision": decision}), 200
    except Exception as error:
        print(f"Error handling review decision: {error}", flush=True)
        return jsonify({"status": "error", "message": str(error)}), 500


################# ADVISORY WORKERS #########################


class AnalysisInterrupted(Exception):
    """The deadline timer fired while the targeted analysis was running."""


async def assess_request(job: Job, requestId="", topic=""):
    within_mandate = topic in MANDATE_TOPICS
    knowledge_sufficient = within_mandate and topic in KNOWLEDGE_BASE
    result = {"withinMandate": within_mandate, "knowledgeSufficient": knowledge_sufficient}
    await report(requestId, "advisory", "Assess request", "Advisory", topic, result)
    return result


async def decline_request(job: Job, requestId="", topic="", requester=""):
    await report(requestId, "advisory", "Request declined / referred", "Advisory", topic,
                 {"to": requester, "reason": f"'{pretty(topic)}' is outside DMI's climate-science mandate"})


async def propose_scope(job: Job, requestId="", topic="", deadline=""):
    scope = f"Climate-science advice on {pretty(topic)}"
    await report(requestId, "advisory", "Propose scope and deadline", "Advisory", topic,
                 {"scope": scope, "deadline": deadline})
    return {"scope": scope}


async def targeted_analysis(job: Job, requestId="", topic="", deadline="", analysisSeconds=3):
    seconds = int(analysisSeconds or 0)
    await asyncio.sleep(seconds)
    if seconds >= duration_seconds(deadline):
        # The boundary timer has fired and Zeebe has cancelled this job, so
        # the unfinished analysis is not logged as a completed step.
        raise AnalysisInterrupted(requestId)
    await report(requestId, "advisory", "Perform targeted analysis", "Research", topic,
                 {"analysisStatus": "complete", "durationSeconds": seconds})
    return {"analysisStatus": "complete"}


async def targeted_analysis_exception_handler(exception: Exception, job: Job):
    if isinstance(exception, AnalysisInterrupted):
        print(f"[Worker] Analysis for {exception} interrupted by the deadline timer", flush=True)
        return
    await job.set_failure_status(f"Failed job. Error: {exception}")


async def summarise_preliminary(job: Job, requestId="", topic="", deadline=""):
    await report(requestId, "advisory", "Summarise preliminary results", "Research", topic,
                 {"analysisStatus": "preliminary", "reason": f"Deadline {deadline} reached"})
    return {"analysisStatus": "preliminary"}


async def prepare_advice(job: Job, requestId="", topic="", knowledgeSufficient=False,
                         analysisStatus=None, revision=0):
    revision = int(revision or 0) + 1
    if knowledgeSufficient:
        basis = KNOWLEDGE_BASE.get(topic, "existing knowledge")
    else:
        basis = f"{analysisStatus} targeted analysis"
    # Advice based on preliminary results gets uncertainty caveats when reworked
    caveats = analysisStatus == "preliminary" and revision > 1
    advice = f"Advice on {pretty(topic)} based on {basis}"
    if caveats:
        advice += " (preliminary, with uncertainty caveats)"
    await report(requestId, "advisory", "Prepare advice", "Advisory", topic,
                 {"revision": revision, "basis": basis, "uncertaintyCaveats": caveats})
    return {"revision": revision, "advice": advice, "uncertaintyCaveats": caveats}


async def quality_check(job: Job, requestId="", topic="", analysisStatus=None,
                        uncertaintyCaveats=False):
    approved = not (analysisStatus == "preliminary" and not uncertaintyCaveats)
    reason = "" if approved else "Advice on preliminary results needs uncertainty caveats"
    await report(requestId, "advisory", "Quality-check and sign off", "Advisory", topic,
                 {"approved": approved, "reason": reason})
    return {"approved": approved}


async def send_advice(job: Job, requestId="", topic="", requester="", advice=""):
    await report(requestId, "advisory", "Advice sent", "Advisory", topic,
                 {"to": requester, "advice": advice})


################# KLIMASTATUS WORKERS #########################


async def compile_klimastatus(job: Job):
    year = datetime.now(timezone.utc).year
    topics = sorted(KNOWLEDGE_BASE)
    await report(f"KS-{job.process_instance_key}", "klimastatus", "Compile Klimastatus report",
                 "Research", payload={"year": year, "topicsCovered": topics})
    return {"klimastatusYear": year}


async def publish_klimastatus(job: Job, klimastatusYear=None):
    await report(f"KS-{job.process_instance_key}", "klimastatus", "Klimastatus published",
                 "Research", payload={"report": f"Klimastatus {klimastatusYear}"})


################# RESEARCH WORKERS #########################


async def conduct_research(job: Job, projectId="", topic=""):
    await report(projectId, "research", "Conduct scientific research", "Research", topic)


async def forecast_climate_trends(job: Job, projectId="", topic=""):
    await report(projectId, "research", "Forecast climate trends", "Research", topic)


async def write_manuscript(job: Job, projectId="", topic="", title=""):
    await report(projectId, "research", "Write manuscript", "Research", topic, {"title": title})


async def submit_manuscript(job: Job, projectId="", topic="", submissions=0):
    submissions = int(submissions or 0) + 1
    await report(projectId, "research", "Submit manuscript to journal", "Research", topic,
                 {"submission": submissions})
    return {"submissions": submissions}


async def revise_manuscript(job: Job, projectId="", topic="", decision=""):
    action = "revise and resubmit" if decision == "revise" else "choose another journal"
    await report(projectId, "research", "Revise manuscript or choose new journal", "Research",
                 topic, {"decision": decision, "action": action})


async def add_to_knowledge_base(job: Job, projectId="", topic="", title=""):
    KNOWLEDGE_BASE[topic] = f"Published NCKF paper: {title}"
    await report(projectId, "research", "Add published paper to knowledge base", "Research",
                 topic, {"knowledgeBaseTopics": sorted(KNOWLEDGE_BASE)})


# job type -> (function, variables to fetch, options)
WORKERS = {
    "assess-request": (assess_request, ["requestId", "topic"], {}),
    "decline-request": (decline_request, ["requestId", "topic", "requester"], {}),
    "propose-scope": (propose_scope, ["requestId", "topic", "deadline"], {}),
    "targeted-analysis": (
        targeted_analysis,
        ["requestId", "topic", "deadline", "analysisSeconds"],
        # long enough that Zeebe doesn't hand the job to another worker mid-analysis
        {"timeout_ms": 300_000, "exception_handler": targeted_analysis_exception_handler},
    ),
    "summarise-preliminary": (summarise_preliminary, ["requestId", "topic", "deadline"], {}),
    "prepare-advice": (
        prepare_advice,
        ["requestId", "topic", "knowledgeSufficient", "analysisStatus", "revision"],
        {},
    ),
    "quality-check": (
        quality_check, ["requestId", "topic", "analysisStatus", "uncertaintyCaveats"], {}
    ),
    "send-advice": (send_advice, ["requestId", "topic", "requester", "advice"], {}),
    "compile-klimastatus": (compile_klimastatus, [], {}),
    "publish-klimastatus": (publish_klimastatus, ["klimastatusYear"], {}),
    "conduct-research": (conduct_research, ["projectId", "topic"], {}),
    "forecast-climate-trends": (forecast_climate_trends, ["projectId", "topic"], {}),
    "write-manuscript": (write_manuscript, ["projectId", "topic", "title"], {}),
    "submit-manuscript": (submit_manuscript, ["projectId", "topic", "submissions"], {}),
    "revise-manuscript": (revise_manuscript, ["projectId", "topic", "decision"], {}),
    "add-to-knowledge-base": (add_to_knowledge_base, ["projectId", "topic", "title"], {}),
}


async def deploy_and_work():
    global client, worker
    for attempt in range(1, 46):
        try:
            channel = grpc.aio.insecure_channel(ZEEBE_ADDRESS)
            client = ZeebeClient(grpc_channel=channel)
            worker = ZeebeWorker(grpc_channel=channel)
            for task_type, (function, variables, options) in WORKERS.items():
                worker.task(task_type=task_type, variables_to_fetch=variables, **options)(function)

            deployment = await client.deploy_process(*BPMN_FILES)
            print(f"[Camunda] BPMNs deployed: {deployment}", flush=True)
            break
        except Exception as error:
            cause = getattr(error, "__cause__", None)
            print(
                f"[Camunda] deployment attempt {attempt} failed: {error!r}; cause={cause!r}",
                flush=True,
            )
            if attempt == 45:
                raise
            await asyncio.sleep(2)

    await worker.work()


def serve_http():
    # Siddhi's HTTP sink keeps connections open and reuses them. Flask's dev
    # server sometimes closes them without answering, and Siddhi then drops
    # commands while it reconnects. waitress handles keep-alive properly.
    serve(app, host="0.0.0.0", port=5001, threads=8)


async def main():
    global event_loop
    event_loop = asyncio.get_running_loop()
    threading.Thread(target=serve_http, daemon=True).start()
    await deploy_and_work()


if __name__ == "__main__":
    asyncio.run(main())
