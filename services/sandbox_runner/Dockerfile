FROM python:3.12-slim

WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PYTHONPATH=/app

COPY services/sandbox_runner/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY services/sandbox_runner /app/services/sandbox_runner

EXPOSE 8000
CMD ["uvicorn", "services.sandbox_runner.app:app", "--host", "0.0.0.0", "--port", "8000"]

