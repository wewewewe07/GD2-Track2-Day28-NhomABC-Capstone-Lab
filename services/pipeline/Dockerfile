FROM python:3.12-slim
WORKDIR /app
COPY services/pipeline/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r requirements.txt && useradd -u 10001 -m pipeline
COPY services/pipeline /app/pipeline
COPY data /app/data
COPY contracts /app/contracts
COPY scripts/data /app/scripts
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
USER 10001
CMD ["uvicorn", "pipeline.app:app", "--host", "0.0.0.0", "--port", "8000", "--workers", "1", "--no-access-log"]
