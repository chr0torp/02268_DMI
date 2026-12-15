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

`logging_service/XES/` gets one XES file per process (`advisory`, `research`, `klimastatus`) per run. Event names are the BPMN element names, and the lane (Advisory / Research) is stored both as `org:resource` and as `role`, so the logs can be loaded straight into a process-mining tool and checked against the models.

---

## Compliance check (Process DoCtoR)

`compliance/` holds two DCR graphs with the rules the logs must follow, in the Process DoCtoR editor format (figures in `report/*_compliance.png`). Process DoCtoR matches log events to the graph by label and role, so the labels are the BPMN element names and the roles are the lanes.

| Rule | Meaning | DCR relations |
|---|---|---|
| A1 | Every request is assessed before it is declined or answered | Advice request received →• and •→ Assess request; Assess request →• Request declined / referred and →• the group *Answer request* |
| A2 | A request is either declined or answered, not both | Propose scope and deadline →% Request declined / referred; Request declined / referred →% *Answer request* |
| A3 | No analysis or advice work before the ministry has confirmed scope and deadline | Propose scope and deadline →• Scope & deadline confirmed →• Perform targeted analysis, Summarise preliminary results and Prepare advice |
| A4 | No advice is sent before its latest version has passed Quality-check and sign off | Prepare advice →• and •→ Quality-check and sign off; Quality-check and sign off →• and →◇ Advice sent |
| A5 | Advice that has been agreed must be sent | Scope & deadline confirmed •→ Advice sent |
| A6 | Advice is sent once, and then the case is closed | Advice sent →% *Answer request* |
| R1 | Research is only done in a funded project | Research project funded →• the group *Research work* |
| R2 | Only a manuscript based on finished research and forecasts is submitted | *Research work* →• Write manuscript →• Submit manuscript to journal |
| R3 | Every submission gets a review decision, and decisions only follow submissions | Submit manuscript to journal →• and •→ Review decision received |
| R4 | Only peer-reviewed versions enter the knowledge base | Review decision received →• and →◇ Add published paper to knowledge base; Submit manuscript to journal →◇ Add published paper to knowledge base |
| R5 | Revision only follows a decision, and a revised manuscript is resubmitted | Review decision received →• Revise manuscript or choose new journal •→ Submit manuscript to journal |
| R6 | Once the paper is in the knowledge base, the project is closed | Add published paper to knowledge base →% the group *Peer review* |

Build the logs to check:

```bash
python compliance/make_logs.py              # latest run in logging_service/logs
python compliance/make_logs.py 261129_164845
```

This writes, next to the graphs:

- `advisory_log.xes` and `research_log.xes`: the traces of the run.
- `advisory_violations.xes` and `research_violations.xes`: one made-up trace per way of breaking a rule (named after the rule), to show that the check catches them.

The XES files from a new run in `logging_service/XES/` can also be checked directly.

To check, open Conformance Checking on processdoctor.compute.dtu.dk, load `advisory_rules.xml` with `advisory_log.xes` (or `research_rules.xml` with `research_log.xes`), and press Check! in the normal (not alignment) view. All traces of the 29 November run should conform, and every trace in the violation logs should fail.

The graphs only see which steps happened, not their outcome: if a quality check rejected the advice and it was sent anyway, the log would look the same as after an approval. The same holds for review decisions. What the graphs do catch is advice or a manuscript that is changed after its check without being checked again. The Klimastatus log has two steps per trace and is not checked.

To stop the stack:

```bash
docker compose down
```
