FROM python:3.12-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY gip_ingest ./gip_ingest
ENV PYTHONUNBUFFERED=1
ENTRYPOINT ["python", "-m", "gip_ingest"]
CMD ["live"]
