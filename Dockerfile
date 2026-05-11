FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

# System deps + Java 17 (for PySpark)
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
       build-essential gcc git curl wget openjdk-17-jre-headless \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

# Copy requirements and install
COPY requirements.txt .
RUN python -m pip install --upgrade pip setuptools wheel \
    && pip install --no-cache-dir -r requirements.txt

# Download Snowflake JARs
RUN mkdir -p /opt/spark/jars && \
    wget -q -O /opt/spark/jars/spark-snowflake_2.12-2.16.0-spark_3.4.jar \
      https://repo1.maven.org/maven2/net/snowflake/spark-snowflake_2.12/2.16.0-spark_3.4/spark-snowflake_2.12-2.16.0-spark_3.4.jar && \
    wget -q -O /opt/spark/jars/snowflake-jdbc-3.14.4.jar \
      https://repo1.maven.org/maven2/net/snowflake/snowflake-jdbc/3.14.4/snowflake-jdbc-3.14.4.jar

ENV SPARK_HOME=/opt/spark
ENV PYSPARK_PYTHON=/usr/local/bin/python
ENV PYSPARK_DRIVER_PYTHON=/usr/local/bin/python

# Copy project
COPY . /app/

CMD ["python", "run_full_pipeline.py"]
