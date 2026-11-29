FROM python:3.12-slim
WORKDIR /app
COPY sink.py .
ENV PYTHONUNBUFFERED=1
EXPOSE 8088
CMD ["python", "sink.py"]
