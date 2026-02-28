FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY src /app/src
COPY data /app/data
COPY outputs /app/outputs
COPY .env.example /app/.env.example
COPY run_pipeline_prod.sh /app/run_pipeline_prod.sh
RUN chmod +x /app/run_pipeline_prod.sh

ENTRYPOINT ["/app/run_pipeline_prod.sh"]
