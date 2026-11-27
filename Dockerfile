FROM python:3.12-slim

# spark needs java
RUN apt-get update \
    && apt-get install -y --no-install-recommends default-jre-headless \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# install the packages first, so a code change does not reinstall everything
COPY pyproject.toml .
RUN mkdir -p src/cablewatch && touch src/cablewatch/__init__.py \
    && pip install --no-cache-dir -e ".[dev]"

# download the delta and kafka jars once while building, not every time a container starts
COPY src/cablewatch/spark.py src/cablewatch/spark.py
RUN python -c "from cablewatch.spark import get_spark; get_spark().stop()"

COPY . .

ENV PYTHONUNBUFFERED=1
CMD ["cablewatch", "--help"]
