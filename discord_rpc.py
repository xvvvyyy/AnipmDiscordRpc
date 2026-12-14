import asyncio
import logging
import os
import queue
import sys
import threading
import time
import traceback

from flask import Flask, jsonify, request
from flask_cors import CORS
from pypresence import Presence

if sys.stdout is None:
    sys.stdout = open(os.devnull, "w")
if sys.stderr is None:
    sys.stderr = open(os.devnull, "w")

CLIENT_ID = "1561512577966538842"
PORT = 6969
DEBUG = os.environ.get("RPC_DEBUG") == "1"
PIPES = range(9, -1, -1)
KEEPALIVE_SECONDS = 15
SEEK_THRESHOLD = 5
WATCHED_KEYS = ("title", "episode", "hasVideo", "isPaused", "largeImage", "smallImage")

app = Flask(__name__)
CORS(app)
logging.getLogger("werkzeug").setLevel(logging.INFO if DEBUG else logging.ERROR)

update_queue = queue.Queue()


def log(message):
    if DEBUG:
        print(message, flush=True)


def drop(client):
    try:
        writer = getattr(client, "sock_writer", None)
        if writer is not None:
            writer.close()
    except Exception:
        pass


def connect(loop):
    for pipe in PIPES:
        client = Presence(CLIENT_ID, pipe=pipe, loop=loop)
        try:
            client.connect()
            log(f"connected to discord on pipe {pipe}")
            return client
        except Exception:
            drop(client)
    log("could not find discord, is it open?")
    return None


def has_changed(new, old):
    if old is None:
        return True
    if any(new.get(key) != old.get(key) for key in WATCHED_KEYS):
        return True
    return abs((new.get("currentTime") or 0) - (old.get("currentTime") or 0)) > SEEK_THRESHOLD


def send_activity(rpc, data, now):
    title = data.get("title") or "ani.pm"
    episode = data.get("episode") or "Watching"
    has_video = bool(data.get("hasVideo"))
    paused = bool(data.get("isPaused"))
    current = data.get("currentTime") or 0
    duration = data.get("duration") or 0
    small = data.get("smallImage")

    state = f"{episode} (Paused)" if has_video and paused else episode

    start = None
    end = None
    if has_video and not paused:
        start = int(now - current)
        if duration > 30 and duration > current:
            end = int(now + duration - current)

    rpc.update(
        pid=os.getpid(),
        activity_type=3,
        details=title,
        state=state,
        large_image=data.get("largeImage") or "logo",
        large_text=title,
        small_image=small,
        small_text="ani.pm" if small else None,
        start=start,
        end=end,
    )
    log(f"updated status: {title} - {state}")


def rpc_worker():
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)

    rpc = None
    last_data = None
    last_sent = 0.0

    while True:
        data = update_queue.get()
        if data is None:
            break

        now = time.time()
        if not has_changed(data, last_data) and now - last_sent < KEEPALIVE_SECONDS:
            continue

        try:
            if rpc is None:
                rpc = connect(loop)
            if rpc is None:
                continue
            send_activity(rpc, data, now)
            last_data = data
            last_sent = now
        except Exception:
            traceback.print_exc()
            drop(rpc)
            rpc = None


threading.Thread(target=rpc_worker, daemon=True).start()


@app.route("/update", methods=["POST"])
def update_presence():
    data = request.get_json(silent=True)
    if not data:
        return jsonify({"status": "no_data"}), 400

    while True:
        try:
            update_queue.get_nowait()
        except queue.Empty:
            break

    update_queue.put(data)
    return jsonify({"status": "ok"})


if __name__ == "__main__":
    print(f"rpc server running on http://127.0.0.1:{PORT}", flush=True)
    app.run(host="127.0.0.1", port=PORT, debug=DEBUG, use_reloader=False)