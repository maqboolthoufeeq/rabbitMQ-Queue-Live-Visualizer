#!/usr/bin/env python3
"""
Single Worker Priority Queue Simulation
────────────────────────────────────────
One Celery worker listens to: critical → medium → low

How it works:
  - All tasks are submitted in priority order (critical first).
  - The single worker processes tasks queue-by-queue.
  - With prefetch_multiplier=1 it takes one task at a time.
  - You will see: ALL critical done, THEN medium, THEN low.

Run this via docker-compose (done automatically by run.sh):
  QUEUES=critical,medium,low docker compose --profile sim run --rm simulator
"""

import os
import sys
import time

sys.path.insert(0, '/app')

from celery_app import app
from tasks import process

# ─── Config (set by run.sh via env var) ────────────────────────
_raw = os.environ.get('QUEUES', 'critical,medium,low')
SELECTED_QUEUES = [q.strip() for q in _raw.split(',')
                   if q.strip() in ('critical', 'medium', 'low')]

TASKS_PER_QUEUE = 4      # how many tasks to submit per queue
TASK_DURATION   = 3      # seconds each task takes to "process"
SUBMIT_GAP      = 0.8    # seconds between queue submissions (makes priority visible)

# ─── Terminal Colors ────────────────────────────────────────────
R = '\033[91m'   # red    → critical
Y = '\033[93m'   # yellow → medium
G = '\033[92m'   # green  → low
C = '\033[96m'   # cyan   → headers
B = '\033[1m'    # bold
D = '\033[2m'    # dim
X = '\033[0m'    # reset

COLORS = {'critical': R, 'medium': Y, 'low': G}


# ─── Helpers ────────────────────────────────────────────────────

def wait_for_broker(retries=30):
    from kombu import Connection
    for i in range(retries):
        try:
            c = Connection('amqp://guest:guest@rabbitmq:5672//')
            c.ensure_connection(max_retries=1)
            c.close()
            return True
        except Exception:
            print(f"\r  {D}connecting to RabbitMQ... ({i+1}/{retries}){X}", end='', flush=True)
            time.sleep(2)
    return False


def bar(queue, count, total=TASKS_PER_QUEUE):
    filled = '█' * count
    empty  = f"{D}{'░' * (total - count)}{X}"
    col    = COLORS.get(queue, C)
    return f"  {col}{queue.upper():8}{X}  [{filled}{empty}]  {count} tasks"


# ─── Main ───────────────────────────────────────────────────────

def main():
    if not SELECTED_QUEUES:
        print("ERROR: No valid queues. Set QUEUES=critical,medium,low")
        sys.exit(1)

    queue_label = ' + '.join(q.upper() for q in SELECTED_QUEUES)

    print(f"\n{C}{B}{'═'*58}")
    print(f"  RABBITMQ DEMO  —  SINGLE WORKER MODE")
    print(f"{'─'*58}")
    print(f"  One worker  →  handles all queues sequentially")
    print(f"{'═'*58}{X}\n")

    print(f"  {B}Queues selected :{X} {queue_label}")
    print(f"  {B}Tasks per queue :{X} {TASKS_PER_QUEUE}")
    print(f"  {B}Task duration   :{X} {TASK_DURATION}s each\n")

    # Connect
    print(f"  {D}Connecting to RabbitMQ...{X}")
    if not wait_for_broker():
        print(f"\n  {R}ERROR: cannot connect to RabbitMQ{X}")
        sys.exit(1)
    print(f"\r  {G}✓ RabbitMQ connected{X}              \n")

    # ── Submit tasks ─────────────────────────────────────────────
    # We submit critical first, then medium, then low (with a small
    # gap between each batch). This mirrors real-world usage where
    # urgent tasks are dispatched with higher priority, and the
    # single worker drains the critical queue before touching medium.

    print(f"  {B}Submitting tasks (priority order):{X}")
    submitted = []   # list of (AsyncResult, task_id, priority)

    for queue in SELECTED_QUEUES:
        col = COLORS.get(queue, C)
        for i in range(TASKS_PER_QUEUE):
            task_id = f"{queue}-{i+1:02d}"
            r = process.apply_async(args=[task_id, queue, TASK_DURATION], queue=queue)
            submitted.append((r, task_id, queue))
        print(f"  {col}  ➜  {TASKS_PER_QUEUE} tasks  →  {queue.upper()} queue{X}")
        time.sleep(SUBMIT_GAP)   # small pause so the worker can start on critical
                                  # before medium tasks arrive

    print(f"\n  {B}Queue depths after submission:{X}")
    for q in SELECTED_QUEUES:
        print(bar(q, TASKS_PER_QUEUE))

    print(f"\n  {D}{'─'*58}{X}")
    print(f"  {B}Watching the single worker complete tasks...{X}")
    print(f"  {D}(priority ordering: CRITICAL → MEDIUM → LOW){X}")
    print(f"  {D}{'─'*58}{X}\n")

    # ── Monitor completions ──────────────────────────────────────
    start   = time.time()
    pending = list(submitted)
    order   = []     # track completion order by priority
    seq     = 1

    while pending:
        still_pending = []
        for r, task_id, priority in pending:
            if r.ready():
                try:
                    result = r.get(timeout=2)
                    worker = result.get('worker', '?') if isinstance(result, dict) else '?'
                except Exception:
                    worker = '?'
                elapsed = time.time() - start
                col = COLORS.get(priority, C)
                order.append(priority)
                short = worker.split('@')[0] if '@' in worker else worker
                print(f"  {seq:2d}.  {col}✓  [{priority.upper():8}]{X}  "
                      f"{task_id:15}  {D}{elapsed:5.1f}s  ← {short}{X}")
                seq += 1
            else:
                still_pending.append((r, task_id, priority))
        pending = still_pending
        if pending:
            time.sleep(0.3)

    total_time = time.time() - start

    # ── Summary ──────────────────────────────────────────────────
    print(f"\n  {C}{'═'*58}")
    print(f"  RESULT  ({len(submitted)} tasks completed in {total_time:.1f}s)")
    print(f"  {'─'*58}")

    for q in SELECTED_QUEUES:
        col = COLORS.get(q, C)
        cnt = order.count(q)
        print(f"  {col}{q.upper():8}{X}  {cnt}/{TASKS_PER_QUEUE} tasks processed")

    print(f"\n  {B}KEY INSIGHT:{X}")
    if len(SELECTED_QUEUES) > 1:
        print(f"  The single worker handled all queues SEQUENTIALLY.")
        print(f"  Tasks were processed in order: CRITICAL → MEDIUM → LOW.")
        print(f"  While it was busy, lower-priority tasks waited in their queues.")
        print(f"\n  {D}Total time ≈ {len(submitted)} tasks × {TASK_DURATION}s = {len(submitted)*TASK_DURATION}s")
        print(f"  (Compare: multi-worker completes all in ~{TASK_DURATION}s in parallel!){X}")
    else:
        print(f"  Single queue, FIFO order. Add more queues to see priority in action.")
        print(f"  {D}Try re-running with CRITICAL + MEDIUM or ALL queues.{X}")

    print(f"  {'═'*58}{X}\n")


if __name__ == '__main__':
    main()
