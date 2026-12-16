FROM python:3.12-slim

WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PYTHONPATH=/app

COPY services/mcp_actions/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY services/common /app/services/common
COPY services/mcp_actions /app/services/mcp_actions

EXPOSE 8000
CMD ["uvicorn", "services.mcp_actions.app:app", "--host", "0.0.0.0", "--port", "8000"]

