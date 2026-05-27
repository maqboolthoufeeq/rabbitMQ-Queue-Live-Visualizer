from celery import Celery
from kombu import Exchange, Queue

app = Celery('rabbitmq_demo')

app.conf.update(
    broker_url='amqp://guest:guest@rabbitmq:5672//',
    result_backend='redis://redis:6379/0',
    task_queues=[
        Queue('critical', Exchange('critical'), routing_key='critical'),
        Queue('medium',   Exchange('medium'),   routing_key='medium'),
        Queue('low',      Exchange('low'),      routing_key='low'),
    ],
    task_default_queue='low',
    task_serializer='json',
    accept_content=['json'],
    result_serializer='json',
    worker_prefetch_multiplier=1,   # fetch one task at a time — needed for priority ordering
    task_acks_late=True,
    broker_connection_retry_on_startup=True,
)
