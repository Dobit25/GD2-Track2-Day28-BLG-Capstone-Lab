FROM python:3.12-slim

WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PYTHONPATH=/app

COPY services/research_agent/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY services/common /app/services/common
COPY services/research_agent /app/services/research_agent

EXPOSE 8000
CMD ["uvicorn", "services.research_agent.app:app", "--host", "0.0.0.0", "--port", "8000"]

