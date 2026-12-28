# One file, three images: producer, stream and dashboard.
FROM python:3.12-slim-bookworm AS base
ENV PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1 PIP_DISABLE_PIP_VERSION_CHECK=1
RUN useradd --create-home app
WORKDIR /app
COPY pyproject.toml constraints.txt README.md LICENSE ./
COPY src ./src
COPY config ./config


FROM base AS producer
# System libraries that opencv-python needs.
RUN apt-get update \
    && apt-get install -y --no-install-recommends libgl1 libglib2.0-0 \
    && rm -rf /var/lib/apt/lists/*
# CPU builds of PyTorch: the default ones bring several GB of CUDA libraries.
RUN pip install --index-url https://download.pytorch.org/whl/cpu torch==2.16.0 torchvision==0.29.2
RUN pip install -c constraints.txt ".[producer]"
COPY scripts/download_assets.py ./scripts/
RUN python scripts/download_assets.py --dir assets
ENV YOLO_CONFIG_DIR=/tmp/ultralytics YOLO_AUTOINSTALL=false
USER app
CMD ["streamsight-producer", "--realtime", "--loop"]


FROM base AS stream
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
    && rm -rf /var/lib/apt/lists/*
RUN pip install -c constraints.txt ".[stream]"
# The Kafka connector is not part of PySpark. These versions are the ones that
# Spark 4.0.5 is built with (see kafka.version and commons-pool2.version in its pom.xml).
ADD --chmod=644 \
    https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.13/4.0.5/spark-sql-kafka-0-10_2.13-4.0.5.jar \
    https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.13/4.0.5/spark-token-provider-kafka-0-10_2.13-4.0.5.jar \
    https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.9.1/kafka-clients-3.9.1.jar \
    https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.12.0/commons-pool2-2.12.0.jar \
    /usr/local/lib/python3.12/site-packages/pyspark/jars/
RUN mkdir -p /data/checkpoints && chown -R app /data
USER app
CMD ["streamsight-stream"]


FROM base AS dashboard
RUN pip install -c constraints.txt ".[dashboard]"
USER app
EXPOSE 8501
CMD ["streamlit", "run", "src/streamsight/dashboard.py", "--server.address=0.0.0.0", "--server.headless=true", "--browser.gatherUsageStats=false"]
