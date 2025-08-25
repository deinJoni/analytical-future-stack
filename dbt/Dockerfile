FROM python:3.11-slim

# Add git for dbt package support
RUN apt-get update \
  && apt-get install -y --no-install-recommends git ca-certificates \
  && rm -rf /var/lib/apt/lists/*

ENV PIP_NO_CACHE_DIR=1
RUN pip install --no-cache-dir "dbt-postgres==1.8.*"

# Non-root user
RUN useradd -ms /bin/bash dbt && mkdir -p /opt/dbt && chown -R dbt:dbt /opt/dbt
USER dbt
WORKDIR /opt/dbt

ENTRYPOINT ["dbt"]