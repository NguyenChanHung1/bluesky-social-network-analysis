FROM python:3.11-slim-bookworm
RUN sed -i 's|http://deb.debian.org|https://deb.debian.org|g' /etc/apt/sources.list.d/debian.sources && \
    apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps && \
    rm -rf /var/lib/apt/lists/*
COPY requirements.txt /opt/
RUN pip install --no-cache-dir -r /opt/requirements.txt
COPY jars.sha256 fetch_jars.py /opt/
RUN python /opt/fetch_jars.py
RUN useradd --uid 1000 --home-dir /tmp --no-create-home spark
ENV JAVA_TOOL_OPTIONS="-Duser.home=/tmp" HADOOP_USER_NAME=spark
ENV PYSPARK_PYTHON=python SPARK_LOCAL_IP=127.0.0.1 HOME=/tmp \
    PYTHONDONTWRITEBYTECODE=1 PYSPARK_SUBMIT_ARGS="--master local[2] --conf spark.ui.enabled=false pyspark-shell"
COPY smoke.py /opt/
WORKDIR /workspace
USER 1000:1000
CMD ["python", "/opt/smoke.py"]
