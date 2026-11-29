FROM python:3.12-slim

WORKDIR /dbt
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# The project is mounted at run time (see docker-compose.yml), so edits need no rebuild.
# dbt writes build artifacts and logs outside the mounted project.
ENV DBT_PROFILES_DIR=/dbt \
    DBT_TARGET_PATH=/tmp/dbt-target \
    DBT_LOG_PATH=/tmp/dbt-logs \
    HOME=/tmp
ENTRYPOINT ["dbt"]
CMD ["--version"]
