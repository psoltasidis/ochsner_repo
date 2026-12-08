#!/usr/bin/env python3
"""
ots_bridge.py - Local bridge & static server for Ochsner / Climatix Dashboard.

Usage:
    python ots_bridge.py
    python ots_bridge.py --open
"""

from __future__ import annotations

import argparse
import base64
import json
import os
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import webbrowser
from datetime import datetime
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import urlparse


DEFAULT_CLIMATIX_HOST = os.environ.get("OTS_HOST", "192.168.178.85")
DEFAULT_CLIMATIX_PATH = os.environ.get("OTS_PATH", "/jsongen.html")
DEFAULT_CLIMATIX_USER = os.environ.get("OTS_USER", "JSON")
DEFAULT_CLIMATIX_PASS = os.environ.get("OTS_PASS", "SBTAdmin!")
DEFAULT_CLIMATIX_PIN = os.environ.get("OTS_PIN", "7659")
DEFAULT_LISTEN_HOST = os.environ.get("OTS_BIND", "0.0.0.0")
DEFAULT_LISTEN_PORT = int(os.environ.get("OTS_PORT", "8080"))
DEFAULT_TIMEOUT_SEC = float(os.environ.get("OTS_TIMEOUT", "4.0"))

# Known Climatix OIDs from your Air Hawk datapoints
OIDS = {
    "flow_target": "ACJz7Y58AAE=",
    "dhw_charge_kw": "ACM2I1sWAAE=",
    "heating_limit_c": "ACM8vI58AAE=",
    "room_target_c": "ASMhEo58AAE=",
    "room_reduced_c": "ASOkTo58AAE=",
    "flow_rate_m3h": "AyIZciiJAAE=",
    "zh_flow_c": "AyIkniiJAAE=",
    "zh_opr_hrs_act": "AyM4rCiJAAE=",
    "starts_today": "AyMePiiJAAE=",
    "starts_total": "AyNkcSiJAAE=",
    "cpr_opr_hrs_act": "AyO+3CiJAAE=",
    "e_engy_h_act": "AyOFhCiJAAE=",
    "e_engy_c_act": "AyOamiiJAAE=",
    "engy_h_act": "AyOvVSiJAAE=",
    "engy_c_act": "AyOwSyiJAAE=",
    "e_engy_dhw_act": "AyPJHSiJAAE=",
    "e_engy_dfr_act": "AyPeUSiJAAE=",
    "engy_dfr_act": "AyPg8iiJAAE=",
    "engy_zhh_act": "AyOEOiiJAAE=",
    "engy_zhdhw_act": "AyMxLSiJAAE=",
    "zh_dhw_req_pct": "BSMdsMdZBgA=",
    "zh_h_req_pct": "BSPGCsdZBgA=",
    "flow_actual_c": "BSPc9MdZBgA=",
    "h_req_pct": "BSPc9MdZCAA=",
    "jaz_dhw_act": "CiMH7CiJAAE=",
    "heat_power_kw": "CiO6JyiJAAE=",
    "jaz_h_act": "CiOJlSiJAAE=",
    "jaz_c_act": "CiOWiyiJAAE=",
    "comp_power_kw": "CiPAhCiJAAE=",
    "tot_elec_2026": "DCP7vSiJAAE=",
    "tot_therm_2026": "DCPOmiiJAAE=",
}


class BridgeState:
    def __init__(
        self,
        climatix_host: str,
        climatix_path: str,
        username: str = DEFAULT_CLIMATIX_USER,
        password: str = DEFAULT_CLIMATIX_PASS,
        pin: str = DEFAULT_CLIMATIX_PIN,
        timeout: float = DEFAULT_TIMEOUT_SEC,
    ) -> None:
        self.climatix_host = climatix_host
        self.climatix_path = climatix_path if climatix_path.startswith("/") else f"/{climatix_path}"
        self.username = username
        self.password = password
        self.pin = pin
        self.timeout = timeout
        self.lock = threading.Lock()
        self.last_ok: dict[str, Any] | None = None
        self.last_error: str | None = None
        self.last_checked_at: str | None = None

    def _build_climatix_url(self) -> str:
        base = f"http://{self.climatix_host}{self.climatix_path}"
        if not self.pin:
            return base
        parsed = urllib.parse.urlsplit(base)
        query_items = dict(urllib.parse.parse_qsl(parsed.query, keep_blank_values=True))
        if "pin" not in query_items and "PIN" not in query_items:
            query_items["pin"] = self.pin
        new_query = urllib.parse.urlencode(query_items)
        return urllib.parse.urlunsplit((parsed.scheme, parsed.netloc, parsed.path, new_query, parsed.fragment))

    def _fetch_climatix_raw(self) -> Any:
        url = self._build_climatix_url()
        headers = {
            "User-Agent": "OTS-Bridge/1.0",
            "Accept": "application/json, text/plain, */*",
        }
        if self.username or self.password:
            token = base64.b64encode(f"{self.username}:{self.password}".encode("utf-8")).decode("ascii")
            headers["Authorization"] = f"Basic {token}"
        if self.pin:
            headers["X-Climatix-Pin"] = self.pin

        req = urllib.request.Request(url, headers=headers)
        with urllib.request.urlopen(req, timeout=self.timeout) as resp:
            raw_bytes = resp.read()
            text = raw_bytes.decode("utf-8", errors="replace").strip()
            try:
                return json.loads(text)
            except json.JSONDecodeError:
                return {"raw": text}

    @staticmethod
    def _extract_oid_map(payload: Any) -> dict[str, Any]:
        oid_map: dict[str, Any] = {}
        if isinstance(payload, dict):
            for k, v in payload.items():
                if isinstance(v, dict) and "val" in v:
                    oid_map[k] = v["val"]
                else:
                    oid_map[k] = v
        elif isinstance(payload, list):
            for item in payload:
                if isinstance(item, dict):
                    oid = item.get("oid") or item.get("id")
                    if oid and ("val" in item or "value" in item):
                        oid_map[oid] = item.get("val", item.get("value"))
        return oid_map

    @staticmethod
    def _to_float(val: Any, default: float | None = None) -> float | None:
        if val is None or isinstance(val, bool):
            return default
        if isinstance(val, (int, float)):
            return float(val)
        cleaned = (
            str(val)
            .replace("kWh", "")
            .replace("kW", "")
            .replace("°C", "")
            .replace("m³/h", "")
            .replace("%", "")
            .replace("h", "")
            .strip()
            .replace(",", ".")
        )
        try:
            return float(cleaned)
        except ValueError:
            return default

    def poll_live(self) -> tuple[int, dict[str, Any]]:
        now_iso = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        try:
            raw_payload = self._fetch_climatix_raw()
            oid_values = self._extract_oid_map(raw_payload)

            heat_kw = self._to_float(oid_values.get(OIDS["heat_power_kw"]))
            comp_kw = self._to_float(oid_values.get(OIDS["comp_power_kw"]))
            cop_now = round(heat_kw / comp_kw, 2) if (heat_kw and comp_kw and comp_kw > 0) else None

            live_data = {
                "ok": True,
                "connected": True,
                "timestamp": now_iso,
                "source": self._build_climatix_url(),
                "datapoints_received": len(oid_values),
                "metrics": {
                    "heat_power_kw": heat_kw,
                    "comp_power_kw": comp_kw,
                    "cop_live": cop_now,
                    "flow_rate_m3h": self._to_float(oid_values.get(OIDS["flow_rate_m3h"])),
                    "flow_actual_c": self._to_float(oid_values.get(OIDS["flow_actual_c"])),
                    "flow_target_c": self._to_float(oid_values.get(OIDS["flow_target"])),
                    "heating_req_pct": self._to_float(oid_values.get(OIDS["h_req_pct"])),
                    "starts_today": self._to_float(oid_values.get(OIDS["starts_today"])),
                    "starts_total": self._to_float(oid_values.get(OIDS["starts_total"])),
                    "cpr_opr_hrs_act": self._to_float(oid_values.get(OIDS["cpr_opr_hrs_act"])),
                    "zh_opr_hrs_act": self._to_float(oid_values.get(OIDS["zh_opr_hrs_act"])),
                    "jaz_h_act": self._to_float(oid_values.get(OIDS["jaz_h_act"])),
                    "jaz_dhw_act": self._to_float(oid_values.get(OIDS["jaz_dhw_act"])),
                    "jaz_c_act": self._to_float(oid_values.get(OIDS["jaz_c_act"])),
                    "tot_elec_2026_kwh": self._to_float(oid_values.get(OIDS["tot_elec_2026"])),
                    "tot_therm_2026_kwh": self._to_float(oid_values.get(OIDS["tot_therm_2026"])),
                    "e_engy_h_act_kwh": self._to_float(oid_values.get(OIDS["e_engy_h_act"])),
                    "e_engy_dhw_act_kwh": self._to_float(oid_values.get(OIDS["e_engy_dhw_act"])),
                    "e_engy_c_act_kwh": self._to_float(oid_values.get(OIDS["e_engy_c_act"])),
                    "e_engy_dfr_act_kwh": self._to_float(oid_values.get(OIDS["e_engy_dfr_act"])),
                    "engy_zhh_act_kwh": self._to_float(oid_values.get(OIDS["engy_zhh_act"])),
                    "engy_zhdhw_act_kwh": self._to_float(oid_values.get(OIDS["engy_zhdhw_act"])),
                },
                "oids": oid_values,
            }

            with self.lock:
                self.last_ok = live_data
                self.last_error = None
                self.last_checked_at = now_iso

            return 200, live_data

        except (urllib.error.URLError, TimeoutError, OSError, ValueError) as exc:
            err_msg = f"Climatix ({self.climatix_host}{self.climatix_path}) nicht erreichbar: {exc}"
            with self.lock:
                self.last_error = err_msg
                self.last_checked_at = now_iso
                cached = dict(self.last_ok) if self.last_ok else None

            body = {
                "ok": False,
                "connected": False,
                "timestamp": now_iso,
                "error": err_msg,
                "cached_available": cached is not None,
                "cached": cached,
            }
            return 502, body

    def health_status(self) -> dict[str, Any]:
        with self.lock:
            return {
                "ok": True,
                "bridge": "running",
                "climatix_host": self.climatix_host,
                "climatix_path": self.climatix_path,
                "auth_configured": bool(self.username or self.password),
                "pin_configured": bool(self.pin),
                "last_checked_at": self.last_checked_at,
                "last_error": self.last_error,
                "has_cached_live": self.last_ok is not None,
            }


def make_handler(base_dir: Path, state: BridgeState):
    class OtsBridgeHandler(SimpleHTTPRequestHandler):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, directory=str(base_dir), **kwargs)

        def end_headers(self) -> None:
            self.send_header("Access-Control-Allow-Origin", "*")
            self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
            self.send_header("Access-Control-Allow-Headers", "Content-Type")
            self.send_header("Cache-Control", "no-store")
            super().end_headers()

        def do_OPTIONS(self) -> None:
            self.send_response(204)
            self.end_headers()

        def do_POST(self) -> None:
            parsed = urlparse(self.path)
            if parsed.path == "/inform":
                self.send_response(204)
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            self.send_response(405)
            self.send_header("Content-Length", "0")
            self.end_headers()

        def _send_json(self, status_code: int, payload: dict[str, Any]) -> None:
            raw = json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8")
            self.send_response(status_code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self) -> None:
            parsed = urlparse(self.path)
            path = parsed.path

            if path == "/api/health":
                self._send_json(200, state.health_status())
                return

            if path == "/api/live":
                code, payload = state.poll_live()
                self._send_json(code, payload)
                return

            if path in ("/", "/index.html"):
                dashboard_file = base_dir / "ochsner_dashboard.html"
                if dashboard_file.exists():
                    self.path = "/ochsner_dashboard.html"
                return super().do_GET()

            return super().do_GET()

        def log_message(self, format: str, *args: Any) -> None:
            msg = format % args
            if "/inform" in msg:
                return
            ts = datetime.now().strftime("%H:%M:%S")
            sys.stdout.write(f"[{ts}] {self.address_string()} - {msg}\n")

    return OtsBridgeHandler


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="OTS Bridge & Dashboard Server")
    parser.add_argument("--host", default=DEFAULT_CLIMATIX_HOST, help="Climatix IP/host (default: 192.168.178.85)")
    parser.add_argument("--path", default=DEFAULT_CLIMATIX_PATH, help="Climatix endpoint path (default: /jsongen.html)")
    parser.add_argument("--user", default=DEFAULT_CLIMATIX_USER, help="Climatix HTTP username (default: JSON)")
    parser.add_argument("--password", "--pass", dest="password", default=DEFAULT_CLIMATIX_PASS, help="Climatix HTTP password")
    parser.add_argument("--pin", default=DEFAULT_CLIMATIX_PIN, help="Climatix PIN (default: 7659)")
    parser.add_argument("--bind", default=DEFAULT_LISTEN_HOST, help="Bind address for bridge HTTP server (default: 0.0.0.0)")
    parser.add_argument("--port", type=int, default=DEFAULT_LISTEN_PORT, help="HTTP port (default: 8080)")
    parser.add_argument("--timeout", type=float, default=DEFAULT_TIMEOUT_SEC, help="Climatix request timeout in seconds")
    parser.add_argument("--open", action="store_true", help="Open the dashboard in browser after starting")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    base_dir = Path(__file__).resolve().parent
    state = BridgeState(
        climatix_host=args.host,
        climatix_path=args.path,
        username=args.user,
        password=args.password,
        pin=args.pin,
        timeout=args.timeout,
    )

    handler_cls = make_handler(base_dir, state)
    server = ThreadingHTTPServer((args.bind, args.port), handler_cls)

    local_url = f"http://127.0.0.1:{args.port}/ochsner_dashboard.html"
    print(f"OTS Bridge running on http://{args.bind}:{args.port}")
    print(f"Dashboard URL  : {local_url}")
    print(f"Live API       : http://127.0.0.1:{args.port}/api/live")
    print(f"Health API     : http://127.0.0.1:{args.port}/api/health")
    print(f"Climatix Target: http://{args.host}{args.path} (user={args.user})")

    if args.open:
        def _open_later() -> None:
            time.sleep(0.6)
            try:
                webbrowser.open(local_url)
            except Exception:
                pass
        threading.Thread(target=_open_later, daemon=True).start()

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nStopping OTS Bridge...")
    finally:
        server.server_close()


if __name__ == "__main__":
    main()