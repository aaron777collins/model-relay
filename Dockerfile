FROM python:3.13-slim
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /app
COPY pyproject.toml ./
COPY --chown=10001:10001 relay ./relay
RUN pip install --no-cache-dir '.[server]'
USER 10001:10001
CMD ["uvicorn", "relay.server:app", "--host", "0.0.0.0", "--port", "8080", "--ws", "websockets-sansio", "--ws-max-size", "3145728", "--no-access-log"]
