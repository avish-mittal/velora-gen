import json
import logging
import os
import queue
import threading
from datetime import datetime
from flask import Flask, Response, jsonify, redirect, request, send_file

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
LIVE_HTML = os.path.join(os.path.dirname(os.path.abspath(__file__)), "live.html")
MUSIC_MP3 = os.path.join(os.path.dirname(os.path.abspath(__file__)), "music.mp3")
STATE_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "live_state.json")

app = Flask("velora_live")
logging.getLogger("werkzeug").setLevel(logging.ERROR)
logging.getLogger("werkzeug").propagate = False

_LOCK = threading.Lock()
_RECENT_LOGS = []
_SUBSCRIBERS = []
_SOLVE_TIMES = []
_STATS_REF = None
_STARTED = False
_PUSH_SECRET = os.environ.get("LIVE_SECRET", "velora_live_777").strip()
_REMOTE_TOTALS = {"valid": 0, "locked": 0, "invalid": 0, "captcha_solved": 0, "captcha_failed": 0, "avg_solve": 0.0}

if os.path.exists(STATE_FILE):
    try:
        _REMOTE_TOTALS.update(json.load(open(STATE_FILE, "r", encoding="utf-8")))
    except Exception:
        pass


def _count_lines(rel_path: str) -> int:
    p = os.path.join(BASE_DIR, rel_path)
    try:
        with open(p, "r", encoding="utf-8", errors="ignore") as f:
            return sum(1 for l in f if l.strip())
    except Exception:
        return 0


def _get_totals() -> dict:
    if _STATS_REF is not None:
        valid = _count_lines("output/email_verified.txt")
        locked = _count_lines("output/locked.txt")
        invalid = _count_lines("output/invalid.txt")
        solved = int(_STATS_REF.get("captcha_solved", 0))
        failed = int(_STATS_REF.get("captcha_failed", 0))
        with _LOCK:
            avg_s = (sum(_SOLVE_TIMES) / len(_SOLVE_TIMES)) if _SOLVE_TIMES else 0.0
        return {
            "valid": valid,
            "locked": locked,
            "invalid": invalid,
            "captcha_solved": solved,
            "captcha_failed": failed,
            "avg_solve": round(avg_s, 2),
        }
    with _LOCK:
        return dict(_REMOTE_TOTALS)


def _broadcast(payload_dict: dict):
    payload = json.dumps(payload_dict)
    with _LOCK:
        subs = list(_SUBSCRIBERS)
    for q in subs:
        try:
            q.put_nowait(payload)
        except Exception:
            pass


def push_log(tag: str, message: str, worker: str = ""):
    ev = {
        "time": datetime.now().strftime("%H:%M:%S"),
        "tag": str(tag or "INFO").upper(),
        "worker": str(worker or ""),
        "message": str(message or ""),
    }
    with _LOCK:
        _RECENT_LOGS.append(ev)
        if len(_RECENT_LOGS) > 500:
            del _RECENT_LOGS[:-500]
    _broadcast({"type": "log", "event": ev, "totals": _get_totals()})


def record_solve_time(sec: float):
    with _LOCK:
        _SOLVE_TIMES.append(float(sec))
        if len(_SOLVE_TIMES) > 100:
            del _SOLVE_TIMES[:-100]


@app.route("/")
def index():
    return redirect("/live")


@app.route("/live")
def live_page():
    return send_file(LIVE_HTML)


@app.route("/music.mp3")
def music_file():
    if os.path.exists(MUSIC_MP3):
        return send_file(MUSIC_MP3, mimetype="audio/mpeg")
    return ("Not found", 404)


@app.route("/api/push", methods=["POST"])
def api_push():
    if _PUSH_SECRET and request.headers.get("X-Live-Secret", "") != _PUSH_SECRET:
        return jsonify({"ok": False, "error": "unauthorized"}), 401
    data = request.get_json(silent=True) or {}
    totals = data.get("totals")
    if isinstance(totals, dict):
        with _LOCK:
            for k in ("valid", "locked", "invalid", "captcha_solved", "captcha_failed", "avg_solve"):
                if k in totals:
                    _REMOTE_TOTALS[k] = totals[k]
            try:
                json.dump(_REMOTE_TOTALS, open(STATE_FILE, "w", encoding="utf-8"))
            except Exception:
                pass
    ev = data.get("event")
    if isinstance(ev, dict):
        with _LOCK:
            _RECENT_LOGS.append(ev)
            if len(_RECENT_LOGS) > 500:
                del _RECENT_LOGS[:-500]
        _broadcast({"type": "log", "event": ev, "totals": _get_totals()})
    elif totals:
        _broadcast({"type": "totals", "totals": _get_totals()})
    return jsonify({"ok": True})


@app.route("/api/events")
def sse_events():
    q = queue.Queue(maxsize=200)
    with _LOCK:
        _SUBSCRIBERS.append(q)
        init_logs = list(_RECENT_LOGS[-200:])

    init_payload = json.dumps({
        "type": "init",
        "logs": init_logs,
        "totals": _get_totals(),
    })

    def stream():
        try:
            yield f"data: {init_payload}\n\n"
            while True:
                try:
                    msg = q.get(timeout=10)
                    yield f"data: {msg}\n\n"
                except queue.Empty:
                    yield f"data: {json.dumps({'type': 'totals', 'totals': _get_totals()})}\n\n"
        finally:
            with _LOCK:
                if q in _SUBSCRIBERS:
                    _SUBSCRIBERS.remove(q)

    return Response(stream(), mimetype="text/event-stream", headers={
        "Cache-Control": "no-cache",
        "X-Accel-Buffering": "no",
    })


def start_live_server(stats_dict: dict = None, port: int = 8080) -> bool:
    global _STATS_REF, _STARTED
    if stats_dict is not None:
        _STATS_REF = stats_dict
    if _STARTED:
        return True
    _STARTED = True

    def _run():
        try:
            app.run(host="0.0.0.0", port=int(port), debug=False, use_reloader=False, threaded=True)
        except Exception:
            pass

    t = threading.Thread(target=_run, daemon=True)
    t.start()
    return True


if __name__ == "__main__":
    port = int(os.environ.get("SERVER_PORT") or os.environ.get("PORT") or 8080)
    print(f"[Velora Live] Running on http://0.0.0.0:{port}/live")
    app.run(host="0.0.0.0", port=port, debug=False, use_reloader=False, threaded=True)
