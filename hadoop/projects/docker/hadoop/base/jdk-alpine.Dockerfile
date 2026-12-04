# Dockerfile for Hadoop deploying in Docker containers (Alpine, multi-stage build)

ARG USER_HOME_ARG=/home/bigdata
ARG HADOOP_HOME_ARG=$USER_HOME_ARG/hadoop

# ======================
# Builder Stage
# ======================
FROM alpine:3.20 AS builder

LABEL maintainer="Sergei Usovik <usovik@bmstu.ru>"

ARG USER_HOME_ARG
ARG HADOOP_HOME_ARG
ARG HADOOP_VERSION=3.3.6
ARG HADOOP_URL=https://dlcdn.apache.org/hadoop/common

WORKDIR $USER_HOME_ARG

# Alpine repository mirror (can be replaced via --build-arg)
ARG APK_MIRROR=https://dl-cdn.alpinelinux.org/alpine
RUN sed -i "s|https://dl-cdn.alpinelinux.org/alpine|${APK_MIRROR}|g" /etc/apk/repositories

RUN apk add --no-cache bash wget tar

# Install hadoop
RUN mkdir hadoop && \
    wget -q -P sources $HADOOP_URL/hadoop-$HADOOP_VERSION/hadoop-$HADOOP_VERSION.tar.gz && \
    tar -xf sources/hadoop-$HADOOP_VERSION.tar.gz --directory hadoop --strip-components 1 && \
    rm -rf sources hadoop/share/doc

# Native Hadoop libraries are built against glibc and crash the DataNode JVM (SIGSEGV) on musl-based Alpine,
# so they are removed: Hadoop falls back to its builtin Java implementations
RUN rm -rf hadoop/lib/native

# Copy hadoop configuration files
COPY ["config/hdfs", "config/yarn", "config/mapreduce", "$HADOOP_HOME_ARG/etc/hadoop/"]

# ======================
# Final Stage
# ======================
FROM eclipse-temurin:8-jre-alpine

ARG USER_HOME_ARG
ARG HADOOP_HOME_ARG

ARG APK_MIRROR=https://dl-cdn.alpinelinux.org/alpine
RUN sed -i "s|https://dl-cdn.alpinelinux.org/alpine|${APK_MIRROR}|g" /etc/apk/repositories

RUN apk add --no-cache bash sudo tini openssh procps

ENV HADOOP_HOME=$HADOOP_HOME_ARG
ENV HADOOP_CONF_DIR=$HADOOP_HOME/etc/hadoop
ENV PATH=$HADOOP_HOME/bin:$HADOOP_HOME:$PATH

RUN addgroup bigdata && \
    adduser --ingroup bigdata -h $USER_HOME_ARG --shell /bin/bash --disabled-password bigdata && \
    echo "bigdata:12345" | chpasswd && \
    echo "bigdata ALL=NOPASSWD:/usr/sbin/sshd" >> /etc/sudoers && \
    ssh-keygen -A

COPY --from=builder --chown=bigdata:bigdata $HADOOP_HOME $HADOOP_HOME

RUN echo "export JAVA_HOME=/opt/java/openjdk" >> $HADOOP_CONF_DIR/hadoop-env.sh

WORKDIR $USER_HOME_ARG

COPY entrypoint.sh /usr/local/bin/
RUN chmod 755 /usr/local/bin/entrypoint.sh

USER bigdata

ENTRYPOINT ["/sbin/tini", "--", "/usr/local/bin/entrypoint.sh"]
CMD ["alpine"]
