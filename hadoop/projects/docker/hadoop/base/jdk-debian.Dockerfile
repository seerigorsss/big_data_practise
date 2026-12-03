# Dockerfile for Hadoop deploying in Docker containers (multi-stage build)

ARG USER_HOME_ARG=/home/bigdata
ARG HADOOP_HOME_ARG=$USER_HOME_ARG/hadoop

# ======================
# Builder Stage
# ======================
FROM eclipse-temurin:8-jdk AS builder

LABEL maintainer="Sergei Usovik <usovik@bmstu.ru>"

ARG USER_HOME_ARG
ARG HADOOP_HOME_ARG
ARG HADOOP_VERSION=3.3.6
ARG HADOOP_URL=https://dlcdn.apache.org/hadoop/common

WORKDIR $USER_HOME_ARG

# Ubuntu mirror (archive.ubuntu.com can be replaced by a closer/faster mirror via --build-arg)
ARG APT_MIRROR=http://archive.ubuntu.com/ubuntu
RUN sed -i "s|http://archive.ubuntu.com/ubuntu|${APT_MIRROR}|g; s|http://security.ubuntu.com/ubuntu|${APT_MIRROR}|g" \
        /etc/apt/sources.list /etc/apt/sources.list.d/*.sources 2>/dev/null || true
RUN apt-get -o Acquire::Retries=5 update && apt-get install -y wget && \
    apt-get clean && rm -rf /var/lib/apt/lists/*

# Install hadoop
RUN mkdir hadoop && \
    wget -q -P sources $HADOOP_URL/hadoop-$HADOOP_VERSION/hadoop-$HADOOP_VERSION.tar.gz && \
    tar -xf sources/hadoop-$HADOOP_VERSION.tar.gz --directory hadoop --strip-components 1 && \
    rm -rf sources hadoop/share/doc

# Copy hadoop configuration files
COPY ["config/hdfs", "config/yarn", "config/mapreduce", "$HADOOP_HOME_ARG/etc/hadoop/"]

# ======================
# Final Stage
# ======================
FROM eclipse-temurin:8-jre

ARG USER_HOME_ARG
ARG HADOOP_HOME_ARG

# Ubuntu mirror (archive.ubuntu.com can be replaced by a closer/faster mirror via --build-arg)
ARG APT_MIRROR=http://archive.ubuntu.com/ubuntu
RUN sed -i "s|http://archive.ubuntu.com/ubuntu|${APT_MIRROR}|g; s|http://security.ubuntu.com/ubuntu|${APT_MIRROR}|g" \
        /etc/apt/sources.list /etc/apt/sources.list.d/*.sources 2>/dev/null || true
RUN apt-get -o Acquire::Retries=5 update && apt-get install -y --no-install-recommends openssh-server sudo tini && \
    apt-get clean && rm -rf /var/lib/apt/lists/*

RUN useradd -m -d $USER_HOME_ARG -s /bin/bash -p "$(openssl passwd -1 12345)" bigdata && \
    echo "bigdata ALL=NOPASSWD:/usr/sbin/service ssh start" >> /etc/sudoers

ENV HADOOP_HOME=$HADOOP_HOME_ARG
ENV HADOOP_CONF_DIR=$HADOOP_HOME/etc/hadoop
ENV PATH=$HADOOP_HOME/bin:$HADOOP_HOME:$PATH

# Copy hadoop from the builder stage
COPY --from=builder --chown=bigdata:bigdata $HADOOP_HOME $HADOOP_HOME

# Append a java home directory
RUN echo "export JAVA_HOME=/opt/java/openjdk" >> $HADOOP_CONF_DIR/hadoop-env.sh

COPY entrypoint.sh /usr/local/bin/
RUN chmod 755 /usr/local/bin/entrypoint.sh

WORKDIR $USER_HOME_ARG
USER bigdata

ENTRYPOINT ["tini", "--", "/usr/local/bin/entrypoint.sh"]
