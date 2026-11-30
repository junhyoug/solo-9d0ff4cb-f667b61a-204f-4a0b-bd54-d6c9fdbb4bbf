"""Flask ops page for the log-compression sample.

Run locally:   python app.py
In container:  gunicorn --workers 1 --threads 8 app:app
"""

from __future__ import annotations

import atexit
import os

from flask import Flask, jsonify, render_template, request

from ops_controller import Config, OpsController, OpsError

APP_DIR = os.path.dirname(os.path.abspath(__file__))
app = Flask(__name__)

config = Config.from_env(os.environ.get("WORKER_SCRIPT", os.path.join(APP_DIR, "sample_worker.py")))
controller = OpsController(config)


@app.before_request
def _start_controller() -> None:
    # Starting lazily keeps `flask run` / gunicorn imports side-effect free.
    if app.config.get("START_OPS", True):
        controller.start()


@app.get("/")
def index():
    return render_template("index.html")


@app.get("/api/status")
def api_status():
    # Keep the JSON compact: thread stacks can be long and the page polls 1/s.
    response = jsonify(controller.status())
    response.headers["Cache-Control"] = "no-store"
    return response


@app.post("/api/sample/mode")
def api_sample_mode():
    payload = request.get_json(silent=True) or {}
    try:
        result = controller.set_sample_mode(str(payload.get("mode", "")))
    except OpsError as exc:
        return jsonify({"ok": False, "error": str(exc)}), 409
    return jsonify({"ok": True, "sample": result})


@app.post("/api/report-delay")
def api_report_delay():
    payload = request.get_json(silent=True) or {}
    try:
        seconds = float(payload.get("seconds", 0))
    except (TypeError, ValueError):
        return jsonify({"ok": False, "error": "seconds 必须是数字"}), 400
    try:
        value = controller.set_report_delay(seconds)
    except OpsError as exc:
        return jsonify({"ok": False, "error": str(exc)}), 400
    return jsonify({"ok": True, "report_delay": value})


@app.post("/api/selfcheck/start")
def api_selfcheck_start():
    try:
        round_info = controller.start_selfcheck()
    except OpsError as exc:
        return jsonify({"ok": False, "error": str(exc)}), 409
    return jsonify({"ok": True, "round": round_info})


@app.post("/api/selfcheck/thread")
def api_selfcheck_thread():
    payload = request.get_json(silent=True) or {}
    try:
        thread = int(payload.get("thread"))
    except (TypeError, ValueError):
        return jsonify({"ok": False, "error": "thread 必须是 0、1、2"}), 400
    hold = payload.get("hold")
    if hold is not None:
        hold = bool(hold)
    stall = payload.get("stall")
    if stall is not None:
        try:
            stall = float(stall)
        except (TypeError, ValueError):
            return jsonify({"ok": False, "error": "stall 必须是数字"}), 400
    try:
        config = controller.set_selfcheck_thread(thread, hold=hold, stall=stall)
    except OpsError as exc:
        return jsonify({"ok": False, "error": str(exc)}), 409
    return jsonify({"ok": True, "threads": config})


@app.get("/healthz")
def healthz():
    return jsonify({"ok": True})


def _stop_controller() -> None:
    # The sample also exits on stdin EOF when this process dies, but a clean
    # shutdown should terminate it promptly.  atexit (not a SIGTERM handler)
    # keeps gunicorn's own graceful-shutdown handling intact.
    controller.stop()


atexit.register(_stop_controller)


if __name__ == "__main__":
    # The Flask reloader would fork a second controller and a second worker;
    # keep it off for this ops page.
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", "8000")), debug=False)
