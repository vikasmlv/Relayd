FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY relayd ./relayd
COPY db ./db
RUN useradd -r -u 10001 relayd && chown -R relayd /app
USER relayd
# default = API; compose overrides `command` for worker / reconciler
CMD ["sh", "-c", "uvicorn relayd.api:app_factory --factory --host 0.0.0.0 --port 8000 --workers ${API_WORKERS:-1}"]
