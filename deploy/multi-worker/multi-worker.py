#!/usr/bin/env python3
"""
Multi Worker Parallel Queue Simulation
────────────────────────────────────────
Three dedicated Celery workers, one per queue:

  worker-critical  →  critical queue only
  worker-medium    →  medium   queue only
  worker-low       →  low      queue only

How it works:
  - All tasks are submitted to all three queues at once.
  - Each worker independently drains its own queue.
  - All three queues are processed IN PARALLEL simultaneously.
  - Total time ≈ time for one queue (not all queues combined).

Run via docker-compose (done automatically by run.sh):
  docker compose --profile sim run --rm simulator
"""

import sys
import time
from collections import defaultdict

sys.path.insert(0, '/app')

from celery_app import app
from tasks import process

# ─── Config ────────────────────────────────────────────────────
QUEUES          = ['critical', 'medium', 'low']
TASKS_PER_QUEUE = 4
TASK_DURATION   = 3

WORKER_FOR = {
    'critical': 'worker-critical',
    'medium':   'worker-medium',
    'low':      'worker-low',
}

# ─── Terminal Colors ────────────────────────────────────────────
R = '\033[91m'
Y = '\033[93m'
G = '\033[92m'
C = '\033[96m'
B = '\033[1m'
D = '\033[2m'
X = '\033[0m'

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


# ─── Main ───────────────────────────────────────────────────────

def main():
    print(f"\n{C}{B}{'═'*58}")
    print(f"  RABBITMQ DEMO  —  MULTI WORKER MODE")
    print(f"{'─'*58}")
    print(f"  3 workers  →  each dedicated to one queue")
    print(f"{'═'*58}{X}\n")

    print(f"  {B}Worker layout:{X}")
    for q in QUEUES:
        col = COLORS[q]
        print(f"  {col}  {WORKER_FOR[q]:18}  →  {q.upper()} queue only{X}")

    print(f"\n  {B}Tasks per queue :{X} {TASKS_PER_QUEUE}")
    print(f"  {B}Task duration   :{X} {TASK_DURATION}s each\n")

    print(f"  {D}Connecting to RabbitMQ...{X}")
    if not wait_for_broker():
        print(f"\n  {R}ERROR: cannot connect to RabbitMQ{X}")
        sys.exit(1)
    print(f"\r  {G}✓ RabbitMQ connected{X}              \n")

    # ── Submit ALL tasks to ALL queues at once ───────────────────
    # Unlike single-worker mode, we don't need to stagger submissions.
    # Each queue has its own worker ready and waiting.

    print(f"  {B}Submitting all tasks simultaneously:{X}")
    submitted = []

    for queue in QUEUES:
        col = COLORS[queue]
        for i in range(TASKS_PER_QUEUE):
            task_id = f"{queue}-{i+1:02d}"
            r = process.apply_async(args=[task_id, queue, TASK_DURATION], queue=queue)
            submitted.append((r, task_id, queue))
        print(f"  {col}  ➜  {TASKS_PER_QUEUE} tasks  →  {queue.upper():8}  "
              f"{D}(handled by {WORKER_FOR[queue]}){X}")

    total_tasks = len(submitted)

    print(f"\n  {D}{'─'*58}{X}")
    print(f"  {B}Watching all 3 workers process in parallel...{X}")
    print(f"  {D}(tasks complete from all queues at roughly the same time){X}")
    print(f"  {D}{'─'*58}{X}\n")

    # ── Monitor completions ──────────────────────────────────────
    start      = time.time()
    pending    = list(submitted)
    by_queue   = defaultdict(int)   # completions per queue
    seq        = 1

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
                by_queue[priority] += 1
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
    print(f"  RESULT  ({total_tasks} tasks completed in {total_time:.1f}s)")
    print(f"  {'─'*58}")

    for q in QUEUES:
        col = COLORS[q]
        cnt = by_queue[q]
        print(f"  {col}{q.upper():8}{X}  {cnt}/{TASKS_PER_QUEUE} tasks  "
              f"← processed by {WORKER_FOR[q]}")

    single_worker_time = total_tasks * TASK_DURATION
    speedup = single_worker_time / max(total_time, 0.1)

    print(f"\n  {B}KEY INSIGHT:{X}")
    print(f"  All 3 queues were processed IN PARALLEL.")
    print(f"  Single worker would take  ~{single_worker_time}s  (sequential).")
    print(f"  3 dedicated workers took  ~{total_time:.0f}s   ({speedup:.1f}x faster).")
    print(f"\n  {D}Each worker only ever sees its own queue.")
    print(f"  Critical tasks always have a dedicated worker ready —")
    print(f"  they never wait behind medium or low-priority work.{X}")
    print(f"  {'═'*58}{X}\n")


if __name__ == '__main__':
    main()
