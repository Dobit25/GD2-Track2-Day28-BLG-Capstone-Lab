FROM python:3.12-slim

WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PYTHONPATH=/app

COPY services/agent_api/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY services/common /app/services/common
COPY services/agent_api /app/services/agent_api

EXPOSE 8000
CMD ["uvicorn", "services.agent_api.app:app", "--host", "0.0.0.0", "--port", "8000"]

