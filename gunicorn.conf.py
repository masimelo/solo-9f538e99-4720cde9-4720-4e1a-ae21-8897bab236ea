import os

bind = os.environ.get("GUNICORN_BIND", "0.0.0.0:8080")
workers = 1
threads = 8
timeout = 120
graceful_timeout = 30
accesslog = "-"
errorlog = "-"
loglevel = "info"
