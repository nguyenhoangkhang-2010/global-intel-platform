FROM python:3.12-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY gip_api ./gip_api
ENV PYTHONUNBUFFERED=1
USER nobody
CMD ["uvicorn", "--factory", "gip_api.app:create_app", "--host", "0.0.0.0", "--port", "8000", "--no-access-log"]
