# Manage Equipment (DCR)

This folder contains the DCR part of the project: DMI's **Manage Equipment** support process. Broken sensor data from DMI weather stations raises alarms in Siddhi (CEP). Each alarm starts a case of a DCR graph running on dcrgraphs.net (PAIS), and the graph decides which steps of the repair are allowed. Accepted events are written to an XES log for conformance checking in Process DoCtoR.

Responsible: Mads Degn.

## How it works

```text
send_weather.py ──7073──> Siddhi ──> microservice ──> dcrgraphs.net (the DCR graph)
do_step.py ──────7071──>    ^              │
                            └────7072──────┘  (result: accepted or refused)
                         Siddhi ──> logging service ──> XES/process_log.xes
```

1. `send_weather.py` sends temperature readings (`temp_dry`) for stations 06180, 06183 and 06041, either fake (with faults) or real (DMI's `metObs` API).
2. Siddhi checks each reading with three rules:
   - no value: `DetectMissing`
   - above 50 °C or below -40 °C: `FlagSuspect`
   - the same value 5 times in a row at one station: `FlagSuspect`
3. Siddhi looks up the station's case in its `StationCases` table. An alarm for a station without a case starts a new case.
4. The microservice executes the event on dcrgraphs.net and sends the result back to Siddhi.
5. Siddhi updates its tables. `OutOfService` makes it ignore the station's readings until `Reactivate` (PAIS to CEP), and `CloseTicket` ends the case.
6. Only accepted events reach the logging service, which writes one XES trace per case, with the label and role of each event.

The human steps (register, repair, verify, ...) are simulated with `do_step.py`.

## The DCR graph

`DMI_Equipment_simple.xml` (Process DoCtoR editor format) and `DMI_Equipment_simple.pdf`. It has 8 events and 16 relations. The same graph is built on dcrgraphs.net with **identical event IDs**, because the code executes events by ID.

| ID | Label | Role |
| --- | --- | --- |
| `DetectMissing` | Detect missing data | CEP Monitor |
| `FlagSuspect` | Flag suspect value | CEP Monitor |
| `RegisterFault` | Register fault ticket | IT Support |
| `OutOfService` | Take station out of service | IT Support |
| `Repair` | Repair instrument | Field Technician |
| `Verify` | Verify data | Climatologist |
| `Reactivate` | Reactivate station | IT Support |
| `CloseTicket` | Close fault ticket | IT Support |

## Files

| File | What it does |
| --- | --- |
| `siddhi/EquipmentApp.siddhi` | Detection rules, routing to cases, out-of-service handling, logging |
| `microservice/app.py` | `/execute` endpoint: creates a case if needed, executes the event, reports back |
| `microservice/dcr_helper.py` | Calls the dcrgraphs.net REST API (from the course example) |
| `logging_service/app.py` | Writes `XES/process_log.xes`, using labels and roles from the graph |
| `event_streams/send_weather.py` | Sends fake or real weather readings |
| `event_streams/do_step.py` | Sends one human step, or walks through a whole repair |
| `docker-compose.yml` | Starts Siddhi, the microservice and the logging service |

## Running it

Requirements: Docker Desktop, Python 3, and a dcrgraphs.net account with access to graph `2017163`.

1. Copy `microservice/.env.template` to `microservice/.env` and fill in your dcrgraphs.net username and password. Never commit `.env`.
2. From this folder, start everything and wait for `Siddhi App EquipmentApp deployed successfully`:
   ```
   docker compose up --build
   ```
3. In a second terminal, from this folder:
   ```
   python event_streams/send_weather.py              # fake readings with 3 faults
   python event_streams/do_step.py 06183 --repair    # walk station 06183 through a repair
   python event_streams/send_weather.py --real       # live DMI data (normally no alarms)
   ```
4. Results show in the `microservice` logs (`"status": "success"`) and the Siddhi logs (`EQUIPMENT PROBLEM` for refused steps). The log is in `logging_service/XES/process_log.xes`.
5. Stop with Ctrl+C, then `docker compose down`.

To check the log, open Conformance Checking on processdoctor.compute.dtu.dk, load `DMI_Equipment_simple.xml` and `process_log.xes`, and press Check! in the normal (not alignment) view.

## Ports

| Port | Used for |
| --- | --- |
| 7071 | Siddhi: human steps (`/equipment`) |
| 7072 | Siddhi: results from the microservice (`/middleman`) |
| 7073 | Siddhi: weather readings (`/weather`) |
| 5001 | Microservice (`/execute`, `/enabled_events/<case_id>`) |
| 5010 | Logging service (`/log`) |

## Known limitations

- Siddhi's tables live in memory, so open cases are forgotten when the containers restart.
- `do_step.py` waits 2 seconds after each step; steps sent faster can overtake each other and be refused.
- Running `send_weather.py --real` 5 times within about 10 minutes repeats DMI's latest value and raises a false stuck-sensor alarm.
- The log files keep growing between runs; delete the contents of `logging_service/XES` before a clean run.
