ARG HADOOP_VERSION=3.3.6
ARG SPARK_VERSION=3.5.10
ARG APACHE_MIRROR=https://dlcdn.apache.org

# ======================
# Hadoop builder
# ======================
FROM ubuntu:22.04 AS hadoopBuilder
ARG HADOOP_VERSION
ARG APACHE_MIRROR
ARG APT_MIRROR=http://archive.ubuntu.com/ubuntu
RUN sed -i "s|http://archive.ubuntu.com/ubuntu|${APT_MIRROR}|g; s|http://security.ubuntu.com/ubuntu|${APT_MIRROR}|g" /etc/apt/sources.list \
    && apt-get -o Acquire::Retries=5 update && apt-get install -y wget ca-certificates \
    && apt-get clean && rm -rf /var/lib/apt/lists/*
RUN mkdir /download \
    && wget -q -P /download $APACHE_MIRROR/hadoop/common/hadoop-$HADOOP_VERSION/hadoop-$HADOOP_VERSION.tar.gz \
    && tar -xf /download/hadoop-$HADOOP_VERSION.tar.gz --directory /download --strip-components 1 \
    && rm -rf /download/hadoop-$HADOOP_VERSION.tar.gz /download/share/doc

# ======================
# Spark builder
# ======================
FROM ubuntu:22.04 AS sparkBuilder
ARG SPARK_VERSION
ARG APACHE_MIRROR
ARG APT_MIRROR=http://archive.ubuntu.com/ubuntu
RUN sed -i "s|http://archive.ubuntu.com/ubuntu|${APT_MIRROR}|g; s|http://security.ubuntu.com/ubuntu|${APT_MIRROR}|g" /etc/apt/sources.list \
    && apt-get -o Acquire::Retries=5 update && apt-get install -y wget ca-certificates \
    && apt-get clean && rm -rf /var/lib/apt/lists/*
RUN mkdir /download \
    && wget -q -P /download $APACHE_MIRROR/spark/spark-$SPARK_VERSION/spark-$SPARK_VERSION-bin-hadoop3.tgz \
    && tar -xf /download/spark-$SPARK_VERSION-bin-hadoop3.tgz --directory /download --strip-components 1 \
    && rm /download/spark-$SPARK_VERSION-bin-hadoop3.tgz

# ======================
# Main image
# ======================
FROM ubuntu:22.04 AS main
LABEL maintainer="Sergei Usovik <usovik@bmstu.ru>"

ARG BASE_USER_DIR=/home/bigdata
ARG APT_MIRROR=http://archive.ubuntu.com/ubuntu

RUN useradd -m -d $BASE_USER_DIR -s /bin/bash bigdata

COPY --from=hadoopBuilder --chown=bigdata:bigdata /download/ $BASE_USER_DIR/hadoop/
COPY --from=sparkBuilder --chown=bigdata:bigdata /download/ $BASE_USER_DIR/spark/

ENV HADOOP_HOME=$BASE_USER_DIR/hadoop \
    HADOOP_CONF_DIR=$BASE_USER_DIR/hadoop/etc/hadoop \
    SPARK_HOME=$BASE_USER_DIR/spark \
    SPARK_CONF_DIR=$BASE_USER_DIR/spark/conf \
    JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64 \
    PATH=$BASE_USER_DIR/spark/bin:$BASE_USER_DIR/spark:$BASE_USER_DIR/hadoop/bin:$BASE_USER_DIR/hadoop:$PATH

RUN sed -i "s|http://archive.ubuntu.com/ubuntu|${APT_MIRROR}|g; s|http://security.ubuntu.com/ubuntu|${APT_MIRROR}|g" /etc/apt/sources.list \
    && apt-get -o Acquire::Retries=5 update \
    && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
        openssh-server sudo sed nano tree python3-pip openjdk-11-jdk-headless procps \
    && apt-get clean && rm -rf /var/lib/apt/lists/*

COPY --chown=bigdata:bigdata "etc/requirements.txt" "$BASE_USER_DIR/requirements.txt"

# extra pip options, e.g. a local package mirror: --build-arg PIP_OPTS="--no-index --find-links http://..."
ARG PIP_OPTS=""
RUN python3 -m pip install --no-cache-dir $PIP_OPTS -r $BASE_USER_DIR/requirements.txt \
    && echo "bigdata ALL=NOPASSWD:/usr/sbin/service ssh start" >> /etc/sudoers \
    && usermod --password "$(openssl passwd -1 12345)" bigdata

COPY --chown=bigdata:bigdata ["config/hdfs", "config/yarn", "config/mapreduce", "$HADOOP_CONF_DIR/"]
# hadoop-env.sh from the course points to Java 8: switch it to the installed JDK 11
RUN sed -i "s|^export JAVA_HOME=.*|export JAVA_HOME=$JAVA_HOME|" $HADOOP_CONF_DIR/hadoop-env.sh
COPY --chown=bigdata:bigdata ["config/spark", "$SPARK_CONF_DIR/"]
COPY --chown=bigdata:bigdata scripts/entrypoint.sh /usr/local/bin/
RUN chmod 555 /usr/local/bin/entrypoint.sh

USER bigdata
WORKDIR $BASE_USER_DIR
RUN mkdir -p tmp/spark-events .ssh

EXPOSE 9870 8088 18080 9999

ENTRYPOINT ["/bin/bash", "/usr/local/bin/entrypoint.sh"]
