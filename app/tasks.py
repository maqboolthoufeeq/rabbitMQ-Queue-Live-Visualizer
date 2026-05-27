import time
from celery_app import app


@app.task(bind=True, name='tasks.process')
def process(self, task_id: str, priority: str, duration: int = 3):
    worker = self.request.hostname or 'unknown'
    print(f"  ▶  [{priority.upper():8}]  {task_id}  (worker: {worker})", flush=True)
    time.sleep(duration)
    print(f"  ✓  [{priority.upper():8}]  {task_id}  done", flush=True)
    return {"task_id": task_id, "priority": priority, "worker": worker}
