FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY queueforge ./queueforge
ENV QUEUEFORGE_DB=/data/queueforge.db PYTHONUNBUFFERED=1
RUN mkdir -p /data
CMD ["python", "-m", "uvicorn", "queueforge.api:create_app", "--factory", "--host", "0.0.0.0", "--port", "8000"]
