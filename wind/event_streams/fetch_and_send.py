"""Poll DMI Open Data API for new weather events and POST them to Siddhi."""

import json
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

SIDDHI_URL = "http://localhost:7071/dmi"
POLL_INTERVAL_SECONDS = 60
REQUEST_TIMEOUT = 10

WATERLEVEL_STATIONS = {
    "30357": "Østersøen/indre farvande",
    "20101": "Skagerrak/Limfjorden",
    "21009": "Vestkysten",
    "25149": "Vadehavet",
}


def receive_event(url, timeout=REQUEST_TIMEOUT):
    request = Request(
        url,
        headers={"Accept": "application/json"},
        method="GET",
    )
    with urlopen(request, timeout=timeout) as response:
        response_body = response.read().decode("utf-8")
        return response.status, response_body


def send_event(url, body, timeout=REQUEST_TIMEOUT):
    payload = json.dumps(body).encode("utf-8")
    request = Request(
        url,
        data=payload,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urlopen(request, timeout=timeout) as response:
        response_body = response.read().decode("utf-8")
        return response.status, response_body


def clean_data(data):
    features = data.get("features", [])
    if not features:
        return None
    latest = features[0]
    return {
        "id": latest["id"],
        "value": latest["properties"]["value"],
        "stationId": latest["properties"]["stationId"],
    }


def get_wind_data():
    try:
        wind_url = "https://opendataapi.dmi.dk/v2/metObs/collections/observation/items?stationId=06183&parameterId=wind_speed&limit=1"
        status, body = receive_event(wind_url)
        if status != 200:
            raise RuntimeError(f"HTTP {status}")
        mean_wind_speed = clean_data(json.loads(body))

        gust_url = "https://opendataapi.dmi.dk/v2/metObs/collections/observation/items?stationId=06183&parameterId=wind_gust_past10min&limit=1"
        status, body = receive_event(gust_url)
        if status != 200:
            raise RuntimeError(f"HTTP {status}")
        wind_gust = clean_data(json.loads(body))

        if not mean_wind_speed or not wind_gust:
            return None

        return {
            "id": mean_wind_speed["id"],
            "parameterId": "wind_data",
            "mean_wind_speed": mean_wind_speed["value"],
            "wind_gust": wind_gust["value"],
            "stationId": mean_wind_speed["stationId"],
        }
    except Exception as e:
        print(f"Error fetching wind data: {e}")
        return None


def get_cloudburst_data():
    try:
        url = "https://opendataapi.dmi.dk/v2/metObs/collections/observation/items?stationId=06180&parameterId=precip_past10min&limit=3"
        status, body = receive_event(url)
        if status != 200:
            raise RuntimeError(f"HTTP {status}")

        features = json.loads(body).get("features", [])
        if len(features) < 3:
            return None

        total_rain = sum(f["properties"]["value"] for f in features[:3])
        return {
            "id": features[0]["id"],
            "parameterId": "cloudburst_data",
            "rain": total_rain,
            "stationId": features[0]["properties"]["stationId"],
        }
    except Exception as e:
        print(f"Error fetching cloudburst data: {e}")
        return None


def get_snow_data():
    try:
        url = "https://opendataapi.dmi.dk/v2/metObs/collections/observation/items?stationId=06180&parameterId=precip_past1h&limit=6"
        status, body = receive_event(url)
        if status != 200:
            raise RuntimeError(f"HTTP {status}")

        features = json.loads(body).get("features", [])
        if len(features) < 6:
            return None

        total_snow = sum(f["properties"]["value"] for f in features[:6])
        return {
            "id": features[0]["id"],
            "parameterId": "snow_data",
            "snow": total_snow,
            "stationId": features[0]["properties"]["stationId"],
        }
    except Exception as e:
        print(f"Error fetching snow data: {e}")
        return None


def get_waterlevel_data(station):
    try:
        url = f"https://opendataapi.dmi.dk/v2/oceanObs/collections/observation/items?stationId={station}&parameterId=sealev_dvr&limit=1"
        status, body = receive_event(url)
        if status != 200:
            raise RuntimeError(f"HTTP {status}")

        features = json.loads(body).get("features", [])
        if not features:
            return None

        latest = features[0]
        station_id = latest["properties"]["stationId"]
        return {
            "id": latest["id"],
            "parameterId": "waterlevel_data",
            "waterlevel": latest["properties"]["value"],
            "stationId": station_id,
            "area": WATERLEVEL_STATIONS.get(station_id, "Unknown"),
        }
    except Exception as e:
        print(f"Error fetching water level data for station {station}: {e}")
        return None


def collect_all_events():
    """Fetch the latest event from every configured weather source."""
    candidates = [
        ("wind", get_wind_data()),
        ("cloudburst", get_cloudburst_data()),
        ("snow", get_snow_data()),
    ]
    for station_id in WATERLEVEL_STATIONS:
        candidates.append((f"waterlevel_{station_id}", get_waterlevel_data(station_id)))

    return [(key, event) for key, event in candidates if event is not None]


def watch_and_forward(siddhi_url=SIDDHI_URL, poll_interval=POLL_INTERVAL_SECONDS):
    """Continuously poll DMI and POST only unseen events to Siddhi."""
    last_seen_ids = {}
    print(f"Watching DMI API every {poll_interval}s -> forwarding new events to {siddhi_url}")

    while True:
        for stream_key, event in collect_all_events():
            event_id = event.get("id")
            if last_seen_ids.get(stream_key) == event_id:
                continue  # Already sent this observation; wait for a newer one

            try:
                status, response = send_event(siddhi_url, event)
                last_seen_ids[stream_key] = event_id
                print(f"[NEW - {stream_key}] Sent {event} -> HTTP {status} {response}")
            except (HTTPError, URLError, TimeoutError) as error:
                # Do not record event_id so it retries on the next poll cycle
                print(f"[ERROR - {stream_key}] Failed to POST to {siddhi_url}: {error}")

        time.sleep(poll_interval)


if __name__ == "__main__":
    try:
        watch_and_forward()
    except KeyboardInterrupt:
        print("\nStopped weather event watcher.")
