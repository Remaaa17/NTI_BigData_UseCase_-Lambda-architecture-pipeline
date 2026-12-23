# Flink with PyFlink and the Kafka connector
FROM flink:1.20.3-scala_2.12-java11

RUN apt-get update && \
    apt-get install -y --no-install-recommends python3 python3-pip python3-dev wget && \
    ln -sf /usr/bin/python3 /usr/bin/python && \
    pip3 install --no-cache-dir apache-flink==1.20.0 && \
    wget -q -P /opt/flink/lib/ https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.3.0-1.20/flink-sql-connector-kafka-3.3.0-1.20.jar && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /opt/flink
