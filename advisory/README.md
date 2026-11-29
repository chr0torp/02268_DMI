# Advisory

Runnable version of DMI's advisory and research processes, built the same way as `wind/`. Camunda Zeebe executes the BPMN models, Siddhi routes and checks the incoming events, and a logging service writes XES logs.

- `bpmn/advisory.bpmn`: advice to ministries on request, plus the yearly Klimastatus report.
- `bpmn/research.bpmn`: funded research with external peer review. Accepted papers go into the climate knowledge base that advisory reads from.

---

## Architecture

```text
send_requests.py (plays ministry + journal)
          |
          v
     Siddhi :7071/advisory   -- checks the event against the process state, CEP rule
          |
          v
  communication :5001        -- starts / correlates processes, runs the job workers
          |
          v
        Zeebe  ---> Elasticsearch ---> Operate :8081
          |
   workers report each step to Siddhi :7072/middleman
          |
          v
  logging-service :5010      -- JSON + XES log per process
```

---

## Running it

`wind/` uses the same ports, so stop it first (`docker compose down` in `wind/`).

```bash
cd advisory
docker compose up --build
```

Wait until the `advisory-communication` log shows `BPMNs deployed`. Then, in another terminal:

```bash
python event_streams/send_requests.py demo
```

The demo takes about a minute:

| Case | What happens |
|---|---|
| REQ-001 `sea_level_rise` | Topic is in the knowledge base, so advice comes straight from existing knowledge |
| REQ-002 `energy_prices` | Outside DMI's mandate, so the request is declined / referred |
| REQ-003 `urban_heat` | Knowledge gap; the targeted analysis finishes before the 60 s deadline |
| REQ-004 `urban_heat` | 10 s deadline, 30 s analysis: the timer cuts the analysis short, the quality check rejects the preliminary advice once, and the rework adds uncertainty caveats |
| `urban_heat` project | Second `urban_heat` knowledge gap within an hour, so Siddhi starts a research project. The journal asks for revisions, then accepts |
| REQ-005 `urban_heat` | Now in the knowledge base, so advice without new analysis |

The Klimastatus timer runs a report every 2 minutes, 3 times (`R3/PT2M`). The real cycle is yearly (`R/P1Y`).

Watch the instances in Operate: <http://localhost:8081/operate>

### One step at a time

```bash
python event_streams/send_requests.py request REQ-010 drought --deadline PT60S --analysis 5
python event_streams/send_requests.py confirm REQ-010
python event_streams/send_requests.py research RP-001 arctic_ice --title "Greenland melt"
python event_streams/send_requests.py review RP-001 accepted     # accepted | revise | rejected
```

Siddhi refuses commands that don't fit the current state, for example confirming before DMI has proposed a scope, or a review decision when no manuscript is under review. These refusals show up as `ADVISORY PROBLEM` in the `advisory-siddhi-runtime` log and are not written to the XES log.

---

## How the models are made executable

| BPMN element | Zeebe setting | Done by |
|---|---|---|
| Advice request received (message start) | message `msg_advice_request` | `publish_message` in `/advice_request` |
| Scope & deadline confirmed (catch) | message `msg_scope_confirmed`, correlation key `=requestId` | `publish_message` in `/scope_confirmed` |
| Assess request, Perform targeted analysis, Summarise preliminary results, Prepare advice, Quality-check and sign off, Compile Klimastatus report | service tasks | job workers in `deployer/app.py` |
| Propose scope and deadline (send task), Request declined / Advice sent / Klimastatus published (message end events) | job types | job workers |
| Gateways | FEEL conditions: `withinMandate`, `knowledgeSufficient`, `approved` | set by the worker before the gateway |
| Deadline reached (boundary timer) | `timeDuration =deadline` | deadline comes with the request |
| Research project funded (plain start) | — | `run_process` in `/research_project` |
| Review decision received (catch) | message `msg_review_decision`, correlation key `=projectId` | `publish_message` in `/review_decision` |

The Government, journal and public pools are not executable (`isExecutable="false"`). Their side is played by `send_requests.py`.

The knowledge base and the mandate topics are kept in memory in `deployer/app.py`, so they reset when the container restarts.

---

## Logs

`logging_service/XES/` gets one XES file per process (`advisory`, `research`, `klimastatus`) per run. Event names are the BPMN element names, and `org:resource` is the lane (Advisory / Research), so the logs can be loaded straight into a process-mining tool and checked against the models.

To stop the stack:

```bash
docker compose down
```
