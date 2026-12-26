"""
TV4 - Lightweight Web Server & InfluxDB Bridge (zero extra web frameworks needed).
Serves web_demo/ static files AND exposes GET /api/latest reading live points from InfluxDB.
"""

import http.server
import json
import os
from functools import partial
from influxdb_client import InfluxDBClient

WEB_DIR = os.path.abspath("web_demo")
PORT = int(os.environ.get("WEB_PORT", "8000"))
ENV_PATH = os.path.abspath(".env")


def _load_dotenv_values():
    """Read key=value pairs from local .env (allows updating INFLUX_TOKEN without recreating containers)."""
    values = {}
    if not os.path.isfile(ENV_PATH):
        return values
    try:
        with open(ENV_PATH, "r", encoding="utf-8-sig") as f:
            for raw in f:
                line = raw.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                k, v = line.split("=", 1)
                k = k.strip()
                v = v.strip().strip('"').strip("'")
                if k:
                    values[k] = v
    except OSError:
        pass
    return values


def _cfg(key, default=""):
    dot_val = _load_dotenv_values().get(key, "").strip()
    if dot_val:
        return dot_val
    val = os.environ.get(key, "").strip()
    if val:
        return val
    return default


def query_latest_from_influx():
    url = _cfg("INFLUX_URL", "http://localhost:8086")
    org = _cfg("INFLUX_ORG", "uit-bigdata")
    bucket = _cfg("INFLUX_BUCKET", "ims_bearing")
    token = _cfg("INFLUX_TOKEN", "")
    if not token or token.startswith("replace_"):
        return {
            "mode": "offline_demo",
            "message": "INFLUX_TOKEN not configured in .env; Web UI uses embedded CSV data.",
            "bearings": {},
        }

    flux = f'''
from(bucket: "{bucket}")
  |> range(start: -1h)
  |> filter(fn: (r) => r._measurement == "bearing_telemetry")
  |> last()
'''
    with InfluxDBClient(url=url, token=token, org=org, timeout=5000) as client:
        tables = client.query_api().query(flux, org=org)

    # Because fault_type and test_set are tags, InfluxDB returns one series per (bearing, fault_type, field).
    # Merge deterministically by keeping the newest timestamp per (bearing, field).
    results = {}
    field_times = {}
    bearing_latest_time = {}

    for table in tables:
        for rec in table.records:
            b = rec.values.get("bearing", "B1")
            field = rec.get_field()
            t = rec.get_time()
            key = (b, field)

            if key not in field_times or t >= field_times[key]:
                field_times[key] = t
                results.setdefault(b, {})[field] = rec.get_value()

            if b not in bearing_latest_time or t >= bearing_latest_time[b]:
                bearing_latest_time[b] = t
                results.setdefault(b, {})["fault_type"] = rec.values.get("fault_type", "Unknown")
                results[b]["test_set"] = rec.values.get("test_set", "set2")
                results[b]["time"] = t.isoformat() if hasattr(t, "isoformat") else str(t)

    return {
        "mode": "live_influx",
        "org": org,
        "bucket": bucket,
        "has_data": len(results) > 0,
        "bearings": results,
    }


class Handler(http.server.SimpleHTTPRequestHandler):
    def do_GET(self):
        path_only = self.path.split("?", 1)[0]
        if path_only == "/api/latest":
            try:
                payload = query_latest_from_influx()
                body = json.dumps(payload).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Access-Control-Allow-Origin", "*")
                self.end_headers()
                self.wfile.write(body)
            except Exception as exc:
                body = json.dumps({"mode": "error", "error": str(exc), "bearings": {}}).encode("utf-8")
                self.send_response(500)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Access-Control-Allow-Origin", "*")
                self.end_headers()
                self.wfile.write(body)
            return
        super().do_GET()


def main():
    handler = partial(Handler, directory=WEB_DIR)
    server = http.server.ThreadingHTTPServer(("0.0.0.0", PORT), handler)
    print(f"[Web/API] Serving {WEB_DIR} at http://localhost:{PORT} (API: /api/latest)")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\n[Web/API] Stopped.")


if __name__ == "__main__":
    main()
