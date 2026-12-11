import json
import threading
import time
from urllib.parse import urlencode
from flask import Flask, Response, request
from flask_cors import CORS
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from rich.console import Console
from rich.panel import Panel
from rich.table import Table

PORT = 7001
HOST = "0.0.0.0"
REQUEST_TIMEOUT = 15
START_TIME = time.time()

AUTHOR_NAME = "Hacker Rajput"
AUTHOR_TG = "https://t.me/kunwarviren7"

_UPSTREAM_URL = "https://securegw.paytm.in/order/status"
_UPSTREAM_HOST = "securegw.paytm.in"

_HOP_BY_HOP = {
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailers",
    "transfer-encoding",
    "upgrade",
    "content-encoding",
    "content-length",
    "server",
    "via",
    "x-powered-by",
    "location",
    "set-cookie",
    "strict-transport-security",
    "x-upstream",
}

_STATS_LOCK = threading.Lock()
_STATS = {
    "total": 0,
    "success": 0,
    "errors": 0,
    "total_ms": 0.0,
}

console = Console()


def _create_session() -> requests.Session:
    session = requests.Session()
    retry = Retry(
        total=2,
        backoff_factor=0.12,
        status_forcelist=[502, 503, 504],
        allowed_methods=["GET", "POST"],
    )
    adapter = HTTPAdapter(
        pool_connections=100,
        pool_maxsize=100,
        max_retries=retry,
    )
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    session.headers.update(
        {
            "User-Agent": "RAJPUT-PAY/3.0",
            "Accept": "application/json, text/plain, */*",
            "Connection": "keep-alive",
        }
    )
    return session


http_session = _create_session()

app = Flask(__name__)
app.json.ensure_ascii = False
CORS(app, resources={r"/*": {"origins": "*"}})


def _scrub(text: str) -> str:
    if not text:
        return ""
    return text.replace(_UPSTREAM_URL, "gateway").replace(_UPSTREAM_HOST, "gateway")


def _json_response(data: dict, status: int = 200, extra_headers: list = None) -> Response:
    body = json.dumps(data, ensure_ascii=False, separators=(",", ":"))
    resp = Response(body, status=status, content_type="application/json; charset=utf-8")
    if extra_headers:
        for k, v in extra_headers:
            if k.lower() != "content-type":
                resp.headers[k] = v
    return resp


def _is_txn_success(data: dict) -> bool:
    status_val = str(data.get("STATUS", "")).strip().upper()
    resp_code = str(data.get("RESPCODE", "")).strip()
    resp_msg = str(data.get("RESPMSG", "")).strip().lower()
    if status_val in ("TXN_SUCCESS", "SUCCESS"):
        return True
    if resp_code == "01" and "success" in resp_msg:
        return True
    return False


def _enrich_response(data: dict, force_fail: bool = False) -> dict:
    enriched = dict(data)
    ok = False if force_fail else _is_txn_success(enriched)
    enriched["Style"] = "✅" if ok else "❌"
    enriched["Author"] = AUTHOR_NAME
    enriched["AuthorTG"] = AUTHOR_TG
    return enriched


def _record_stat(ok: bool, elapsed_ms: float):
    with _STATS_LOCK:
        _STATS["total"] += 1
        if ok:
            _STATS["success"] += 1
            _STATS["total_ms"] += elapsed_ms
        else:
            _STATS["errors"] += 1


def _extract_payload() -> dict:
    raw_jd = request.args.get("JsonData") or request.args.get("jsonData") or request.args.get("jsondata")
    if raw_jd:
        try:
            parsed = json.loads(raw_jd)
            if isinstance(parsed, dict):
                return parsed
        except Exception:
            return {"_raw": raw_jd}

    mid = request.args.get("MID") or request.args.get("mid")
    order_id = (
        request.args.get("ORDERID")
        or request.args.get("order_id")
        or request.args.get("orderId")
        or request.args.get("orderid")
    )
    if mid or order_id:
        data = {}
        if mid:
            data["MID"] = mid.strip()
        if order_id:
            data["ORDERID"] = order_id.strip()
        return data

    if request.method == "POST":
        if request.is_json:
            body = request.get_json(silent=True) or {}
            if isinstance(body, dict):
                if "JsonData" in body:
                    val = body["JsonData"]
                    if isinstance(val, str):
                        try:
                            parsed = json.loads(val)
                            if isinstance(parsed, dict):
                                return parsed
                        except Exception:
                            return {"_raw": val}
                    elif isinstance(val, dict):
                        return val
                mid_b = body.get("MID") or body.get("mid")
                oid_b = (
                    body.get("ORDERID")
                    or body.get("order_id")
                    or body.get("orderId")
                    or body.get("orderid")
                )
                if mid_b or oid_b:
                    data = {}
                    if mid_b:
                        data["MID"] = str(mid_b).strip()
                    if oid_b:
                        data["ORDERID"] = str(oid_b).strip()
                    return data
                return body

        form_jd = request.form.get("JsonData") or request.form.get("jsonData")
        if form_jd:
            try:
                parsed = json.loads(form_jd)
                if isinstance(parsed, dict):
                    return parsed
            except Exception:
                return {"_raw": form_jd}

        f_mid = request.form.get("MID") or request.form.get("mid")
        f_oid = (
            request.form.get("ORDERID")
            or request.form.get("order_id")
            or request.form.get("orderId")
        )
        if f_mid or f_oid:
            data = {}
            if f_mid:
                data["MID"] = f_mid.strip()
            if f_oid:
                data["ORDERID"] = f_oid.strip()
            return data

    return {}


def _has_proxy_params() -> bool:
    if request.method == "POST":
        return True
    keys = {k.lower() for k in request.args.keys()}
    if "jsondata" in keys:
        return True
    if "mid" in keys and ("orderid" in keys or "order_id" in keys):
        return True
    return False


def _forward_to_gateway(payload: dict) -> Response:
    t0 = time.perf_counter()

    if "_raw" in payload:
        encoded_json = payload["_raw"]
    else:
        encoded_json = json.dumps(payload, separators=(",", ":"))

    target_url = _UPSTREAM_URL + "?JsonData=" + urlencode({"": encoded_json})[1:]

    try:
        upstream_resp = http_session.get(
            target_url,
            timeout=REQUEST_TIMEOUT,
            allow_redirects=False,
        )
        elapsed_ms = round((time.perf_counter() - t0) * 1000, 2)
        _record_stat(True, elapsed_ms)

        safe_headers = []
        for k, v in upstream_resp.headers.items():
            if k.lower() not in _HOP_BY_HOP:
                safe_headers.append((k, _scrub(v)))

        safe_headers.append(("X-Gateway-Status", "Active"))
        safe_headers.append(("X-Response-Time", f"{elapsed_ms}ms"))

        cleaned_text = _scrub(upstream_resp.text)
        console.log(
            f"[bold cyan]{request.method}[/] [white]{request.path}[/] -> [bold green]{upstream_resp.status_code}[/] [dim]({elapsed_ms} ms)[/]"
        )

        try:
            parsed = json.loads(cleaned_text)
            if isinstance(parsed, dict):
                enriched = _enrich_response(parsed)
                return _json_response(enriched, status=upstream_resp.status_code, extra_headers=safe_headers)
        except Exception:
            pass

        resp = Response(cleaned_text, status=upstream_resp.status_code, content_type=upstream_resp.headers.get("Content-Type", "text/plain; charset=utf-8"))
        for k, v in safe_headers:
            if k.lower() != "content-type":
                resp.headers[k] = v
        return resp

    except requests.exceptions.Timeout:
        elapsed_ms = round((time.perf_counter() - t0) * 1000, 2)
        _record_stat(False, elapsed_ms)
        console.log(f"[bold red]TIMEOUT[/] [white]{request.path}[/] [dim]({elapsed_ms} ms)[/]")
        return _json_response(_enrich_response({"STATUS": "ERROR", "RESPMSG": "Gateway timeout"}, force_fail=True), status=504)
    except requests.exceptions.RequestException:
        elapsed_ms = round((time.perf_counter() - t0) * 1000, 2)
        _record_stat(False, elapsed_ms)
        console.log(f"[bold red]GATEWAY ERROR[/] [white]{request.path}[/] [dim]({elapsed_ms} ms)[/]")
        return _json_response(_enrich_response({"STATUS": "ERROR", "RESPMSG": "Gateway connection failed"}, force_fail=True), status=502)
    except Exception:
        elapsed_ms = round((time.perf_counter() - t0) * 1000, 2)
        _record_stat(False, elapsed_ms)
        return _json_response(_enrich_response({"STATUS": "ERROR", "RESPMSG": "Internal gateway error"}, force_fail=True), status=500)


WEB_UI = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0, maximum-scale=1.0, user-scalable=no">
<meta name="theme-color" content="#002970">
<title>Paytm Dynamic Gateway</title>
<style>
:root {
  --navy: #002970;
  --navy-deep: #001b4d;
  --cyan: #00baf2;
  --cyan-soft: #e6f8fe;
  --bg: #f3f7fc;
  --card: #ffffff;
  --text: #0f172a;
  --muted: #64748b;
  --border: #e2ecf7;
  --ok: #00b86b;
  --ok-bg: #e7faf1;
  --err: #ef4444;
  --err-bg: #fef2f2;
  --warn: #f59e0b;
  --shadow: 0 10px 30px rgba(0, 41, 112, 0.08);
}
* { box-sizing: border-box; margin: 0; padding: 0; -webkit-tap-highlight-color: transparent; }
html, body {
  width: 100%;
  overflow-x: hidden;
  font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Inter, sans-serif;
  background: var(--bg);
  color: var(--text);
  min-height: 100vh;
}
.app-shell {
  max-width: 480px;
  margin: 0 auto;
  min-height: 100vh;
  background: var(--bg);
  padding-bottom: 34px;
  position: relative;
}
.hero {
  background: linear-gradient(145deg, var(--navy) 0%, #003893 58%, #0077c8 100%);
  color: #ffffff;
  padding: 20px 18px 54px;
  border-bottom-left-radius: 28px;
  border-bottom-right-radius: 28px;
  position: relative;
  overflow: hidden;
}
.hero::before {
  content: "";
  position: absolute;
  width: 220px;
  height: 220px;
  border-radius: 50%;
  background: radial-gradient(circle, rgba(0, 186, 242, 0.32) 0%, rgba(0, 186, 242, 0) 70%);
  top: -70px;
  right: -50px;
  animation: floatOrb 6s ease-in-out infinite;
}
.hero::after {
  content: "";
  position: absolute;
  width: 160px;
  height: 160px;
  border-radius: 50%;
  background: radial-gradient(circle, rgba(255, 255, 255, 0.14) 0%, rgba(255, 255, 255, 0) 70%);
  bottom: -60px;
  left: -30px;
  animation: floatOrb 8s ease-in-out infinite reverse;
}
@keyframes floatOrb {
  0%, 100% { transform: translateY(0px) scale(1); }
  50% { transform: translateY(10px) scale(1.06); }
}
.top-bar {
  display: flex;
  justify-content: space-between;
  align-items: center;
  position: relative;
  z-index: 2;
}
.logo-mark {
  display: flex;
  align-items: center;
  gap: 8px;
  font-weight: 800;
  font-size: 1.25rem;
  letter-spacing: -0.02em;
}
.logo-badge {
  display: inline-flex;
  align-items: center;
  justify-content: center;
  background: #ffffff;
  color: var(--navy);
  padding: 4px 10px;
  border-radius: 10px;
  font-weight: 900;
  font-size: 0.92rem;
  box-shadow: 0 4px 14px rgba(0, 0, 0, 0.16);
}
.logo-badge span { color: var(--cyan); }
.status-chip {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  padding: 6px 12px;
  border-radius: 999px;
  font-size: 0.74rem;
  font-weight: 700;
  background: rgba(255, 255, 255, 0.14);
  backdrop-filter: blur(8px);
  border: 1px solid rgba(255, 255, 255, 0.24);
  color: #ffffff;
}
.pulse-dot {
  width: 8px;
  height: 8px;
  border-radius: 50%;
  background: #22c55e;
  box-shadow: 0 0 0 0 rgba(34, 197, 94, 0.75);
  animation: pulseRing 1.8s infinite;
}
.status-chip.offline .pulse-dot {
  background: #f87171;
  box-shadow: 0 0 0 0 rgba(248, 113, 113, 0.75);
}
@keyframes pulseRing {
  0% { box-shadow: 0 0 0 0 rgba(34, 197, 94, 0.75); }
  70% { box-shadow: 0 0 0 8px rgba(34, 197, 94, 0); }
  100% { box-shadow: 0 0 0 0 rgba(34, 197, 94, 0); }
}
.hero-title {
  position: relative;
  z-index: 2;
  margin-top: 18px;
}
.hero-title h1 {
  font-size: 1.32rem;
  font-weight: 800;
  letter-spacing: -0.02em;
}
.hero-title p {
  font-size: 0.82rem;
  color: rgba(255, 255, 255, 0.84);
  margin-top: 4px;
}
.origin-pill {
  margin-top: 12px;
  display: inline-flex;
  align-items: center;
  gap: 8px;
  background: rgba(0, 27, 77, 0.55);
  border: 1px solid rgba(0, 186, 242, 0.45);
  padding: 7px 12px;
  border-radius: 12px;
  font-size: 0.78rem;
  font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
  color: #e0f7ff;
  max-width: 100%;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}
.main-content {
  padding: 0 14px;
  margin-top: -32px;
  position: relative;
  z-index: 3;
}
.metrics-row {
  display: grid;
  grid-template-columns: repeat(3, 1fr);
  gap: 10px;
  margin-bottom: 14px;
}
.metric-card {
  background: var(--card);
  border: 1px solid var(--border);
  border-radius: 16px;
  padding: 12px 10px;
  text-align: center;
  box-shadow: var(--shadow);
  transition: transform 0.2s ease;
}
.metric-card:active { transform: scale(0.97); }
.metric-lbl {
  font-size: 0.67rem;
  font-weight: 700;
  color: var(--muted);
  text-transform: uppercase;
  letter-spacing: 0.04em;
}
.metric-val {
  font-size: 1.02rem;
  font-weight: 800;
  color: var(--navy);
  margin-top: 3px;
}
.segment-tabs {
  display: grid;
  grid-template-columns: 1fr 1fr;
  background: #e6effa;
  padding: 4px;
  border-radius: 14px;
  margin-bottom: 14px;
  position: relative;
}
.seg-btn {
  border: none;
  background: transparent;
  padding: 10px 8px;
  border-radius: 11px;
  font-size: 0.85rem;
  font-weight: 700;
  color: var(--navy);
  cursor: pointer;
  transition: all 0.22s ease;
}
.seg-btn.active {
  background: #ffffff;
  color: var(--navy);
  box-shadow: 0 4px 12px rgba(0, 41, 112, 0.12);
}
.card {
  background: var(--card);
  border: 1px solid var(--border);
  border-radius: 20px;
  padding: 18px 16px;
  box-shadow: var(--shadow);
  margin-bottom: 14px;
  animation: fadeSlideUp 0.32s ease;
}
@keyframes fadeSlideUp {
  from { opacity: 0; transform: translateY(10px); }
  to { opacity: 1; transform: translateY(0); }
}
.tab-panel { display: none; }
.tab-panel.active { display: block; }
.field { margin-bottom: 13px; }
.field label {
  display: block;
  font-size: 0.76rem;
  font-weight: 700;
  color: var(--navy);
  margin-bottom: 6px;
  letter-spacing: 0.01em;
}
.input, .select {
  width: 100%;
  background: #f8fbff;
  border: 1.5px solid #d7e5f5;
  border-radius: 13px;
  padding: 12px 13px;
  font-size: 0.9rem;
  color: var(--text);
  outline: none;
  transition: border-color 0.2s, box-shadow 0.2s;
}
.input:focus, .select:focus {
  border-color: var(--cyan);
  background: #ffffff;
  box-shadow: 0 0 0 4px rgba(0, 186, 242, 0.14);
}
.preview-box {
  background: var(--cyan-soft);
  border: 1px dashed #7fd8f5;
  border-radius: 12px;
  padding: 10px 12px;
  font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
  font-size: 0.73rem;
  color: var(--navy);
  word-break: break-all;
  margin-bottom: 14px;
}
.btn-primary {
  width: 100%;
  padding: 13px 16px;
  border: none;
  border-radius: 14px;
  background: linear-gradient(135deg, var(--cyan) 0%, #0082d6 55%, var(--navy) 100%);
  color: #ffffff;
  font-size: 0.94rem;
  font-weight: 800;
  cursor: pointer;
  box-shadow: 0 8px 20px rgba(0, 130, 214, 0.28);
  transition: transform 0.14s ease, filter 0.18s ease;
  display: flex;
  align-items: center;
  justify-content: center;
  gap: 8px;
}
.btn-primary:active { transform: scale(0.98); }
.btn-secondary-row {
  display: grid;
  grid-template-columns: 1fr 1fr;
  gap: 10px;
  margin-top: 10px;
}
.btn-soft {
  padding: 10px 12px;
  border-radius: 12px;
  border: 1px solid var(--border);
  background: #f8fbff;
  color: var(--navy);
  font-size: 0.8rem;
  font-weight: 700;
  cursor: pointer;
  transition: background 0.15s, transform 0.12s;
}
.btn-soft:active { transform: scale(0.97); background: var(--cyan-soft); }
.spinner {
  width: 16px;
  height: 16px;
  border: 2.5px solid rgba(255, 255, 255, 0.35);
  border-top-color: #ffffff;
  border-radius: 50%;
  animation: spin 0.7s linear infinite;
  display: none;
}
@keyframes spin { to { transform: rotate(360deg); } }
.result-card {
  display: none;
  background: var(--card);
  border: 1px solid var(--border);
  border-radius: 20px;
  overflow: hidden;
  box-shadow: var(--shadow);
  margin-bottom: 14px;
  animation: popIn 0.28s cubic-bezier(0.2, 0.9, 0.2, 1.05);
}
@keyframes popIn {
  from { opacity: 0; transform: scale(0.96) translateY(8px); }
  to { opacity: 1; transform: scale(1) translateY(0); }
}
.result-banner {
  padding: 14px 16px;
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 10px;
}
.result-banner.ok { background: var(--ok-bg); color: #047857; }
.result-banner.err { background: var(--err-bg); color: #b91c1c; }
.result-status-title {
  display: flex;
  align-items: center;
  gap: 8px;
  font-weight: 800;
  font-size: 0.95rem;
}
.result-time {
  font-size: 0.74rem;
  font-weight: 700;
  opacity: 0.85;
}
.kv-grid {
  display: grid;
  grid-template-columns: 1fr 1fr;
  gap: 10px;
  padding: 14px 16px;
  border-bottom: 1px solid var(--border);
}
.kv-item {
  background: #f8fbff;
  border-radius: 11px;
  padding: 9px 10px;
}
.kv-item span {
  display: block;
  font-size: 0.66rem;
  font-weight: 700;
  color: var(--muted);
  text-transform: uppercase;
}
.kv-item strong {
  display: block;
  font-size: 0.82rem;
  color: var(--navy);
  margin-top: 2px;
  word-break: break-all;
}
.json-wrap {
  background: #081329;
  color: #7dd3fc;
  padding: 14px;
  position: relative;
}
.json-wrap pre {
  font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
  font-size: 0.76rem;
  line-height: 1.5;
  overflow-x: auto;
  white-space: pre-wrap;
  word-break: break-word;
}
.copy-mini {
  position: absolute;
  top: 10px;
  right: 10px;
  background: rgba(0, 186, 242, 0.18);
  color: #e0f7ff;
  border: 1px solid rgba(0, 186, 242, 0.45);
  border-radius: 8px;
  padding: 5px 10px;
  font-size: 0.7rem;
  font-weight: 700;
  cursor: pointer;
}
.doc-block { margin-bottom: 16px; }
.doc-block:last-child { margin-bottom: 0; }
.doc-block h3 {
  font-size: 0.88rem;
  font-weight: 800;
  color: var(--navy);
  margin-bottom: 6px;
}
.doc-block p {
  font-size: 0.78rem;
  color: var(--muted);
  margin-bottom: 8px;
}
.code-card {
  position: relative;
  background: #081329;
  color: #a5f3fc;
  border-radius: 13px;
  padding: 13px 12px;
}
.code-card pre {
  font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
  font-size: 0.74rem;
  line-height: 1.5;
  overflow-x: auto;
  white-space: pre-wrap;
  word-break: break-all;
  padding-right: 48px;
}
.footer-card {
  background: linear-gradient(135deg, var(--navy) 0%, #003b99 100%);
  color: #ffffff;
  border-radius: 18px;
  padding: 14px 16px;
  display: flex;
  justify-content: space-between;
  align-items: center;
  gap: 10px;
  box-shadow: var(--shadow);
}
.footer-meta small {
  display: block;
  font-size: 0.68rem;
  color: rgba(255, 255, 255, 0.75);
}
.footer-meta strong {
  font-size: 0.9rem;
  font-weight: 800;
}
.tg-btn {
  text-decoration: none;
  background: var(--cyan);
  color: #001b4d;
  font-weight: 800;
  font-size: 0.78rem;
  padding: 9px 14px;
  border-radius: 11px;
  white-space: nowrap;
  box-shadow: 0 4px 12px rgba(0, 186, 242, 0.35);
}
.toast {
  position: fixed;
  bottom: 20px;
  left: 50%;
  transform: translateX(-50%) translateY(80px);
  background: var(--navy);
  color: #ffffff;
  padding: 10px 18px;
  border-radius: 999px;
  font-size: 0.8rem;
  font-weight: 700;
  box-shadow: 0 10px 25px rgba(0, 0, 0, 0.25);
  transition: transform 0.25s ease;
  z-index: 99;
}
.toast.show { transform: translateX(-50%) translateY(0); }
</style>
</head>
<body>
<div class="app-shell">
  <div class="hero">
    <div class="top-bar">
      <div class="logo-mark">
        <div class="logo-badge">Pay<span>tm</span></div>
        <span>Gateway</span>
      </div>
      <div id="statusChip" class="status-chip">
        <span class="pulse-dot"></span>
        <span id="statusLabel">Checking</span>
      </div>
    </div>
    <div class="hero-title">
      <h1>Dynamic Status Reverse URL</h1>
      <p>Direct root-domain order verification &bull; Port 7001</p>
      <div id="originPill" class="origin-pill">Loading...</div>
    </div>
  </div>

  <div class="main-content">
    <div class="metrics-row">
      <div class="metric-card">
        <div class="metric-lbl">Latency</div>
        <div id="mLatency" class="metric-val">-- ms</div>
      </div>
      <div class="metric-card">
        <div class="metric-lbl">Requests</div>
        <div id="mTotal" class="metric-val">0</div>
      </div>
      <div class="metric-card">
        <div class="metric-lbl">Uptime</div>
        <div id="mUptime" class="metric-val">0s</div>
      </div>
    </div>

    <div class="segment-tabs">
      <button class="seg-btn active" onclick="switchTab('tester', this)">Live Status Check</button>
      <button class="seg-btn" onclick="switchTab('guide', this)">API Guide</button>
    </div>

    <div id="panel-tester" class="tab-panel active">
      <div class="card">
        <div class="field">
          <label for="midInput">Merchant ID (MID)</label>
          <input id="midInput" class="input" type="text" placeholder="Enter MID" autocomplete="off">
        </div>
        <div class="field">
          <label for="orderInput">Order ID (ORDERID)</label>
          <input id="orderInput" class="input" type="text" placeholder="Enter Order ID" autocomplete="off">
        </div>
        <div class="field">
          <label for="modeSelect">Request Mode (Direct Root URL)</label>
          <select id="modeSelect" class="select">
            <option value="GET_JSON">GET /?JsonData=...</option>
            <option value="GET_PARAMS">GET /?MID=...&amp;ORDERID=...</option>
            <option value="POST_JSON">POST / (JSON Body)</option>
          </select>
        </div>
        <div id="previewBox" class="preview-box"></div>
        <button id="checkBtn" class="btn-primary" onclick="runCheck()">
          <span id="btnSpinner" class="spinner"></span>
          <span id="btnText">Verify Payment Status</span>
        </button>
        <div class="btn-secondary-row">
          <button class="btn-soft" onclick="pingHealth(true)">Ping Gateway</button>
          <button class="btn-soft" onclick="resetForm()">Clear Output</button>
        </div>
      </div>

      <div id="resultCard" class="result-card">
        <div id="resultBanner" class="result-banner ok">
          <div id="resultTitle" class="result-status-title">✅ TXN_SUCCESS</div>
          <div id="resultMeta" class="result-time">0 ms</div>
        </div>
        <div id="kvGrid" class="kv-grid"></div>
        <div class="json-wrap">
          <button class="copy-mini" onclick="copyText('jsonOut')">Copy</button>
          <pre id="jsonOut"></pre>
        </div>
      </div>
    </div>

    <div id="panel-guide" class="tab-panel">
      <div class="card">
        <div class="doc-block">
          <h3>1. Direct Root URL in config.json</h3>
          <p>No extra path needed. Set your mapped domain directly:</p>
          <div class="code-card">
            <button class="copy-mini" onclick="copyText('docConfig')">Copy</button>
            <pre id="docConfig"></pre>
          </div>
        </div>
        <div class="doc-block">
          <h3>2. GET Request (JsonData)</h3>
          <div class="code-card">
            <button class="copy-mini" onclick="copyText('docCurlGet')">Copy</button>
            <pre id="docCurlGet"></pre>
          </div>
        </div>
        <div class="doc-block">
          <h3>3. GET Request (Simple Params)</h3>
          <div class="code-card">
            <button class="copy-mini" onclick="copyText('docSimpleGet')">Copy</button>
            <pre id="docSimpleGet"></pre>
          </div>
        </div>
        <div class="doc-block">
          <h3>4. POST Request (JSON Body)</h3>
          <div class="code-card">
            <button class="copy-mini" onclick="copyText('docCurlPost')">Copy</button>
            <pre id="docCurlPost"></pre>
          </div>
        </div>
        <div class="doc-block">
          <h3>5. Python Integration</h3>
          <div class="code-card">
            <button class="copy-mini" onclick="copyText('docPython')">Copy</button>
            <pre id="docPython"></pre>
          </div>
        </div>
      </div>
    </div>

    <div class="footer-card">
      <div class="footer-meta">
        <small>Powered &amp; Built By</small>
        <strong>Hacker Rajput</strong>
      </div>
      <a class="tg-btn" href="https://t.me/kunwarviren7" target="_blank" rel="noopener">Telegram &rarr;</a>
    </div>
  </div>
</div>

<div id="toast" class="toast">Copied</div>

<script>
const ORIGIN = window.location.origin;

function showToast(msg) {
  const t = document.getElementById('toast');
  t.textContent = msg;
  t.classList.add('show');
  setTimeout(() => t.classList.remove('show'), 1800);
}

function fmtTime(sec) {
  const s = Math.floor(sec);
  const h = Math.floor(s / 3600);
  const m = Math.floor((s % 3600) / 60);
  const r = s % 60;
  if (h > 0) return `${h}h ${m}m`;
  if (m > 0) return `${m}m ${r}s`;
  return `${r}s`;
}

function switchTab(name, el) {
  document.querySelectorAll('.tab-panel').forEach(p => p.classList.remove('active'));
  document.querySelectorAll('.seg-btn').forEach(b => b.classList.remove('active'));
  document.getElementById('panel-' + name).classList.add('active');
  el.classList.add('active');
}

function updatePreview() {
  const mid = document.getElementById('midInput').value.trim() || 'YOUR_MID';
  const oid = document.getElementById('orderInput').value.trim() || 'YOUR_ORDER_ID';
  const mode = document.getElementById('modeSelect').value;
  const jd = encodeURIComponent(JSON.stringify({ MID: mid, ORDERID: oid }));
  let txt = '';
  if (mode === 'GET_JSON') txt = `${ORIGIN}?JsonData=${jd}`;
  else if (mode === 'GET_PARAMS') txt = `${ORIGIN}?MID=${encodeURIComponent(mid)}&ORDERID=${encodeURIComponent(oid)}`;
  else txt = `POST ${ORIGIN}`;
  document.getElementById('previewBox').textContent = txt;
}

function initDocs() {
  document.getElementById('originPill').textContent = ORIGIN;
  document.getElementById('docConfig').textContent = JSON.stringify({
    PAYTM_MID: "YOUR_MERCHANT_ID",
    PAYTM_STATUS_URL: ORIGIN
  }, null, 2);

  document.getElementById('docCurlGet').textContent =
`curl -G "${ORIGIN}" \\
  --data-urlencode 'JsonData={"MID":"YOUR_MID","ORDERID":"YOUR_ORDER_ID"}'`;

  document.getElementById('docSimpleGet').textContent =
`curl "${ORIGIN}?MID=YOUR_MID&ORDERID=YOUR_ORDER_ID"`;

  document.getElementById('docCurlPost').textContent =
`curl -X POST "${ORIGIN}" \\
  -H "Content-Type: application/json" \\
  -d '{"MID":"YOUR_MID","ORDERID":"YOUR_ORDER_ID"}'`;

  document.getElementById('docPython').textContent =
`import json, requests
from urllib.parse import urlencode

URL = "${ORIGIN}"
payload = {"MID": "YOUR_MID", "ORDERID": "YOUR_ORDER_ID"}
req = URL + "?JsonData=" + urlencode({"": json.dumps(payload, separators=(",", ":"))})[1:]
res = requests.get(req, timeout=15)
print(res.json())`;
}

async function pingHealth(notify) {
  const chip = document.getElementById('statusChip');
  const label = document.getElementById('statusLabel');
  try {
    const res = await fetch('/health');
    const data = await res.json();
    if (res.ok && data.status === 'online') {
      chip.classList.remove('offline');
      label.textContent = 'Live';
      document.getElementById('mLatency').textContent = `${data.latency_ms} ms`;
      document.getElementById('mTotal').textContent = data.requests_total;
      document.getElementById('mUptime').textContent = fmtTime(data.uptime_sec);
      if (notify) showToast(`Gateway Live (${data.latency_ms} ms)`);
    } else {
      chip.classList.add('offline');
      label.textContent = 'Degraded';
      if (notify) showToast('Gateway Degraded');
    }
  } catch (e) {
    chip.classList.add('offline');
    label.textContent = 'Offline';
    if (notify) showToast('Gateway Unreachable');
  }
}

async function runCheck() {
  const mid = document.getElementById('midInput').value.trim();
  const oid = document.getElementById('orderInput').value.trim();
  const mode = document.getElementById('modeSelect').value;

  if (!mid || !oid) {
    showToast('Enter both MID and ORDERID');
    return;
  }

  const spinner = document.getElementById('btnSpinner');
  const btnText = document.getElementById('btnText');
  spinner.style.display = 'inline-block';
  btnText.textContent = 'Checking...';

  const jd = encodeURIComponent(JSON.stringify({ MID: mid, ORDERID: oid }));
  const t0 = performance.now();

  try {
    let res;
    if (mode === 'POST_JSON') {
      res = await fetch('/', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ MID: mid, ORDERID: oid })
      });
    } else if (mode === 'GET_PARAMS') {
      res = await fetch(`/?MID=${encodeURIComponent(mid)}&ORDERID=${encodeURIComponent(oid)}`);
    } else {
      res = await fetch(`/?JsonData=${jd}`);
    }

    const ms = Math.round(performance.now() - t0);
    const raw = await res.text();
    let parsed = null;
    try { parsed = JSON.parse(raw); } catch (_) {}

    const card = document.getElementById('resultCard');
    const banner = document.getElementById('resultBanner');
    const title = document.getElementById('resultTitle');
    const meta = document.getElementById('resultMeta');
    const kv = document.getElementById('kvGrid');
    const out = document.getElementById('jsonOut');

    card.style.display = 'block';
    const isOk = parsed && parsed.Style === '✅';
    banner.className = 'result-banner ' + (isOk ? 'ok' : 'err');
    title.textContent = `${parsed && parsed.Style ? parsed.Style : '❌'} ${parsed && parsed.STATUS ? parsed.STATUS : 'HTTP ' + res.status}`;
    meta.textContent = `${ms} ms`;

    if (parsed && typeof parsed === 'object') {
      const items = [
        ['Amount', parsed.TXNAMOUNT ? `₹${parsed.TXNAMOUNT}` : '-'],
        ['Mode', parsed.PAYMENTMODE || '-'],
        ['TXN ID', parsed.TXNID || '-'],
        ['Bank Ref', parsed.BANKTXNID || '-'],
        ['Message', parsed.RESPMSG || '-'],
        ['Author', parsed.Author || 'Hacker Rajput']
      ];
      kv.innerHTML = items.map(([k, v]) => `<div class="kv-item"><span>${k}</span><strong>${v}</strong></div>`).join('');
      out.textContent = JSON.stringify(parsed, null, 2);
    } else {
      kv.innerHTML = '';
      out.textContent = raw;
    }

    pingHealth(false);
  } catch (err) {
    showToast('Request failed');
  } finally {
    spinner.style.display = 'none';
    btnText.textContent = 'Verify Payment Status';
  }
}

function resetForm() {
  document.getElementById('resultCard').style.display = 'none';
  showToast('Cleared');
}

function copyText(id) {
  navigator.clipboard.writeText(document.getElementById(id).textContent);
  showToast('Copied to clipboard');
}

document.getElementById('midInput').addEventListener('input', updatePreview);
document.getElementById('orderInput').addEventListener('input', updatePreview);
document.getElementById('modeSelect').addEventListener('change', updatePreview);

initDocs();
updatePreview();
pingHealth(false);
setInterval(() => pingHealth(false), 30000);
</script>
</body>
</html>"""


@app.route("/", methods=["GET", "POST"])
def index():
    if _has_proxy_params():
        payload = _extract_payload()
        if not payload:
            return _json_response(_enrich_response({"STATUS": "ERROR", "RESPMSG": "Missing MID or ORDERID"}, force_fail=True), status=400)
        return _forward_to_gateway(payload)
    return Response(WEB_UI, status=200, content_type="text/html; charset=utf-8")


@app.route("/order/status", methods=["GET", "POST"])
@app.route("/status", methods=["GET", "POST"])
@app.route("/api/status", methods=["GET", "POST"])
def proxy_alias():
    payload = _extract_payload()
    if not payload:
        return _json_response(_enrich_response({"STATUS": "ERROR", "RESPMSG": "Missing JsonData or MID/ORDERID"}, force_fail=True), status=400)
    return _forward_to_gateway(payload)


@app.route("/health", methods=["GET"])
def health():
    t0 = time.perf_counter()
    gateway_ok = False
    try:
        probe = urlencode({"": json.dumps({"MID": "HEALTH", "ORDERID": "PING"}, separators=(",", ":"))})[1:]
        r = http_session.get(_UPSTREAM_URL + "?JsonData=" + probe, timeout=6, allow_redirects=False)
        gateway_ok = r.status_code < 500
    except Exception:
        gateway_ok = False

    latency_ms = round((time.perf_counter() - t0) * 1000, 2)
    with _STATS_LOCK:
        total = _STATS["total"]
        success = _STATS["success"]
        errors = _STATS["errors"]
        avg_ms = round(_STATS["total_ms"] / success, 2) if success else 0.0

    data = {
        "status": "online" if gateway_ok else "degraded",
        "gateway": "connected" if gateway_ok else "unreachable",
        "Style": "✅" if gateway_ok else "❌",
        "port": PORT,
        "latency_ms": latency_ms,
        "uptime_sec": round(time.time() - START_TIME, 1),
        "requests_total": total,
        "requests_success": success,
        "requests_errors": errors,
        "avg_response_ms": avg_ms,
        "Author": AUTHOR_NAME,
        "AuthorTG": AUTHOR_TG,
    }
    return _json_response(data, status=(200 if gateway_ok else 503))


def _print_banner():
    table = Table(show_header=False, box=None, padding=(0, 2))
    table.add_row("[bold cyan]Direct Root URL[/]", f"http://0.0.0.0:{PORT}/")
    table.add_row("[bold cyan]Mobile Web UI[/]", f"http://127.0.0.1:{PORT}/")
    table.add_row("[bold cyan]Health Check[/]", f"http://127.0.0.1:{PORT}/health")
    table.add_row("[bold cyan]Author[/]", f"{AUTHOR_NAME} ({AUTHOR_TG})")
    console.print(Panel(table, title="[bold green]RAJPUT DYNAMIC GATEWAY PRO[/]", border_style="cyan"))


if __name__ == "__main__":
    _print_banner()
    app.run(host=HOST, port=PORT, debug=False, threaded=True, use_reloader=False)