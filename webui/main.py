import asyncio
import os
import re
import queue as thread_queue
from pathlib import Path
from threading import Thread

import docker
import docker.errors
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse

app = FastAPI()

HTML = (Path(__file__).parent / "static" / "index.html").read_text

MODE               = os.environ.get("MODE", "single")
WORKER_CONTAINERS  = [w.strip() for w in os.environ.get("WORKER_CONTAINERS", "").split(",") if w.strip()]
SIMULATOR_CONTAINER = os.environ.get("SIMULATOR_CONTAINER", "")

ANSI_RE  = re.compile(r'\x1b\[[0-9;]*m')
START_RE = re.compile(r'▶\s+\[(\w+)\s*\]\s+(\S+)\s+\(worker:\s*([^)]+)\)')
DONE_RE  = re.compile(r'✓\s+\[(\w+)\s*\]\s+(\S+)\s+done')


def strip_ansi(s: str) -> str:
    return ANSI_RE.sub('', s)


@app.get("/")
async def root():
    return HTMLResponse(HTML())


@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket):
    await ws.accept()

    await safe_send(ws, {
        "type": "init",
        "mode": MODE,
        "workers": WORKER_CONTAINERS,
        "containers": WORKER_CONTAINERS + ([SIMULATOR_CONTAINER] if SIMULATOR_CONTAINER else []),
    })

    tasks = [
        asyncio.create_task(stream_container_logs(ws, name, is_simulator=False))
        for name in WORKER_CONTAINERS
    ]
    if SIMULATOR_CONTAINER:
        tasks.append(asyncio.create_task(
            stream_container_logs(ws, SIMULATOR_CONTAINER, is_simulator=True)
        ))

    try:
        await asyncio.gather(*tasks)
    except (WebSocketDisconnect, Exception):
        for t in tasks:
            t.cancel()


async def stream_container_logs(ws: WebSocket, container_name: str, is_simulator: bool):
    client = docker.from_env()

    if is_simulator:
        # Simulator starts later — poll until it appears (up to 4 minutes)
        found = False
        for _ in range(120):
            try:
                client.containers.get(container_name)
                found = True
                break
            except docker.errors.NotFound:
                await asyncio.sleep(2)

        if not found:
            await safe_send(ws, {
                "type": "container_status",
                "container": container_name,
                "status": "not_found",
            })
            return

        await safe_send(ws, {"type": "sim_started", "container": container_name})
    else:
        await safe_send(ws, {
            "type": "container_status",
            "container": container_name,
            "status": "streaming",
        })

    # Bridge blocking Docker SDK → asyncio via a daemon thread + stdlib Queue
    q: thread_queue.Queue = thread_queue.Queue()

    def reader():
        try:
            container = client.containers.get(container_name)
            for chunk in container.logs(stream=True, follow=True, tail=0):
                line = strip_ansi(chunk.decode("utf-8", errors="replace").rstrip())
                q.put(line)
        except Exception:
            pass
        finally:
            q.put(None)  # sentinel — stream ended

    Thread(target=reader, daemon=True).start()

    while True:
        line = await asyncio.to_thread(q.get)
        if line is None:
            break
        if not line.strip():
            continue

        await safe_send(ws, {"type": "raw_log", "container": container_name, "line": line})

        m = START_RE.search(line)
        if m:
            await safe_send(ws, {
                "type": "task_start",
                "task_id": m.group(2),
                "queue": m.group(1).lower().strip(),
                "worker": m.group(3),
            })
            continue

        m = DONE_RE.search(line)
        if m:
            await safe_send(ws, {
                "type": "task_done",
                "task_id": m.group(2),
                "queue": m.group(1).lower().strip(),
            })

    if is_simulator:
        await safe_send(ws, {"type": "sim_done"})


async def safe_send(ws: WebSocket, msg: dict):
    try:
        await ws.send_json(msg)
    except Exception:
        pass
