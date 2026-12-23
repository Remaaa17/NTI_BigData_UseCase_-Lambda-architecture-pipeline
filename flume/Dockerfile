FROM eclipse-temurin:11-jre

RUN apt-get update && \
    apt-get install -y wget && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /opt
RUN wget -q https://archive.apache.org/dist/flume/1.11.0/apache-flume-1.11.0-bin.tar.gz && \
    tar -xzf apache-flume-1.11.0-bin.tar.gz && \
    mv apache-flume-1.11.0-bin flume && \
    rm apache-flume-1.11.0-bin.tar.gz

# Download and extract Hadoop 3.2.1 (for HDFS sink dependencies)
RUN wget -q https://archive.apache.org/dist/hadoop/common/hadoop-3.2.1/hadoop-3.2.1.tar.gz && \
    tar -xzf hadoop-3.2.1.tar.gz && \
    rm hadoop-3.2.1.tar.gz

RUN cp /opt/hadoop-3.2.1/share/hadoop/common/hadoop-common-3.2.1.jar /opt/flume/lib/ && \
    cp /opt/hadoop-3.2.1/share/hadoop/common/lib/hadoop-auth-3.2.1.jar /opt/flume/lib/ && \
    cp /opt/hadoop-3.2.1/share/hadoop/hdfs/hadoop-hdfs-3.2.1.jar /opt/flume/lib/ && \
    cp /opt/hadoop-3.2.1/share/hadoop/hdfs/hadoop-hdfs-client-3.2.1.jar /opt/flume/lib/ && \
    cp /opt/hadoop-3.2.1/share/hadoop/common/lib/commons-*.jar /opt/flume/lib/ 2>/dev/null || true && \
    rm -f /opt/flume/lib/guava-*.jar && \
    cp /opt/hadoop-3.2.1/share/hadoop/common/lib/guava-*.jar /opt/flume/lib/ && \
    cp /opt/hadoop-3.2.1/share/hadoop/common/lib/woodstox-core-*.jar /opt/flume/lib/ 2>/dev/null || true && \
    cp /opt/hadoop-3.2.1/share/hadoop/common/lib/stax2-api-*.jar /opt/flume/lib/ 2>/dev/null || true && \
    cp /opt/hadoop-3.2.1/share/hadoop/common/lib/htrace-core4-*.jar /opt/flume/lib/ 2>/dev/null || true && \
    cp /opt/hadoop-3.2.1/share/hadoop/common/lib/protobuf-java-*.jar /opt/flume/lib/ 2>/dev/null || true

ENV FLUME_HOME=/opt/flume
ENV HADOOP_HOME=/opt/hadoop-3.2.1
ENV PATH=$PATH:$FLUME_HOME/bin:$HADOOP_HOME/bin

# Create flume-env.sh to set proper JVM heap
RUN echo 'export JAVA_OPTS="-Xms256m -Xmx512m"' > /opt/flume/conf/flume-env.sh

WORKDIR /opt/flume

CMD ["bin/flume-ng", "version"]
