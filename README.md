# RabbitMQ Priority Queue Demo

An educational simulator showing how RabbitMQ priority queues work with Celery workers — runs entirely in Docker, includes a live web UI with real container logs.

**Prerequisites:** Docker + Docker Compose

---

## Quick Start

```bash
./run.sh
```

Pick a mode and open **http://localhost:5902** in your browser.

---

## What It Demonstrates

Three priority queues — **CRITICAL → MEDIUM → LOW** — processed by Celery workers.

| Mode | Workers | What you learn |
|------|---------|----------------|
| **Single Worker** | 1 worker handles all queues | CRITICAL drains completely before MEDIUM starts. Sequential, strict priority. |
| **Multi Worker** | 1 dedicated worker per queue | All queues run in parallel. No queue waits for another. |

---

## How It Works

```
Simulator → RabbitMQ (3 queues) → Celery Worker(s) → Redis (results)
```

- `prefetch_multiplier=1` — worker holds exactly one task at a time, enforcing priority order
- `acks_late=True` — task stays in queue until worker confirms completion (crash-safe)
- 4 tasks per queue, 3 seconds each

---

## Ports

| Service | URL |
|---------|-----|
| Web UI (live logs) | http://localhost:5902 |
| RabbitMQ Management | http://localhost:15900 (guest / guest) |
| RabbitMQ AMQP | localhost:5900 |
| Redis | localhost:5901 |

---

## Project Structure

```
run.sh                          # entry point — interactive menu
app/
  celery_app.py                 # Celery + RabbitMQ/Redis config
  tasks.py                      # the task: sleep N seconds, log start/done
  Dockerfile
deploy/
  single-worker/
    docker-compose.yml          # rabbitmq, redis, 1 worker, webui, simulator
    single-worker.py            # simulation script
  multi-worker/
    docker-compose.yml          # rabbitmq, redis, 3 workers, webui, simulator
    multi-worker.py             # simulation script
webui/
  main.py                       # FastAPI + Docker SDK log streamer (WebSocket)
  static/index.html             # live UI — real logs, task timeline, stats
```

---

## Web UI

The UI streams **real Docker container logs** via the Docker socket — nothing is simulated in the browser. Three panels in multi-worker mode show each worker's logs side-by-side.

- **Left** — worker status cards + pending task pills per queue
- **Center** — live log windows (1 in single mode, 3 side-by-side in multi mode)
- **Right** — stats, task timeline with timestamps, completed tasks list
