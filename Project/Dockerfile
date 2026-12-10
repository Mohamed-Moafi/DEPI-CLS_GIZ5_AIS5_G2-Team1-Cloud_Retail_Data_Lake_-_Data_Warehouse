# One image for both services: the source-system API mimic and the Spark pipeline.
FROM python:3.12-slim-bookworm

ENV DEBIAN_FRONTEND=noninteractive PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1 HOME=/home/app

# Java for Spark, curl for health checks, Microsoft ODBC 18 for the Synapse dedicated pool (notebooks 06/07)
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps curl gnupg ca-certificates unixodbc-dev \
 && curl -fsSL https://packages.microsoft.com/keys/microsoft.asc | gpg --dearmor -o /usr/share/keyrings/microsoft-prod.gpg \
 && echo "deb [arch=amd64,arm64 signed-by=/usr/share/keyrings/microsoft-prod.gpg] https://packages.microsoft.com/debian/12/prod bookworm main" > /etc/apt/sources.list.d/mssql-release.list \
 && apt-get update && ACCEPT_EULA=Y apt-get install -y --no-install-recommends msodbcsql18 \
 && ln -s "$(dirname "$(dirname "$(readlink -f "$(which java)")")")" /opt/java \
 && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/opt/java

WORKDIR /app
COPY requirements.txt .
RUN pip install -r requirements.txt && python -m ipykernel install --sys-prefix --name python3

COPY . .
# best effort: pre-download the Hadoop-Azure jar so ADLS mode does not need Maven at start-up (skipped if the build has no internet)
RUN python docker/prefetch_jars.py || echo "jar prefetch skipped"

ENV CYBERLIFE_STORAGE_MODE=localfs CYBERLIFE_LOCAL_FS_BASE=/app/lake_local AZURE_CONTAINER=cyberlifedata CYBERLIFE_ENV=local \
    SOURCE_STATE_DIR=/app/source_state PREFECT_HOME=/app/.prefect
EXPOSE 8000
CMD ["python", "pipeline.py", "--once"]
