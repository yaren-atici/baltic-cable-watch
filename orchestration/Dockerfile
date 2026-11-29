# same start as the main Dockerfile, so docker reuses those layers (java, spark, delta jars)
FROM python:3.12-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends default-jre-headless \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY pyproject.toml .
RUN mkdir -p src/cablewatch && touch src/cablewatch/__init__.py \
    && pip install --no-cache-dir -e ".[dev]"

COPY src/cablewatch/spark.py src/cablewatch/spark.py
RUN python -c "from cablewatch.spark import get_spark; get_spark().stop()"

# airflow gets its own virtualenv, so its packages do not clash with spark and dbt
RUN python -m venv /opt/airflow-venv \
    && /opt/airflow-venv/bin/pip install --no-cache-dir "apache-airflow[postgres]==3.4.0" \
       --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.4.0/constraints-3.12.txt"

COPY . .

# airflow starts its parts as `airflow ...` commands, so its folder goes on the PATH (at the end, our python stays first)
ENV AIRFLOW_HOME=/opt/airflow PYTHONUNBUFFERED=1 PATH="${PATH}:/opt/airflow-venv/bin"
CMD ["airflow", "standalone"]
