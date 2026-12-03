FROM ubuntu:22.04

LABEL maintainer="Sergei Usovik <usovik@bmstu.ru>"

ARG HADOOP_VERSION=3.3.6
ARG HADOOP_URL=https://dlcdn.apache.org/hadoop/common

# ======================
# Install packages
# ======================
# Ubuntu mirror (archive.ubuntu.com can be replaced by a closer/faster mirror via --build-arg)
ARG APT_MIRROR=http://archive.ubuntu.com/ubuntu
RUN sed -i "s|http://archive.ubuntu.com/ubuntu|${APT_MIRROR}|g; s|http://security.ubuntu.com/ubuntu|${APT_MIRROR}|g" \
        /etc/apt/sources.list /etc/apt/sources.list.d/*.sources 2>/dev/null || true
RUN apt-get -o Acquire::Retries=5 update && \
    DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
        openssh-server sudo tini wget ca-certificates openjdk-8-jdk-headless && \
    apt-get clean && rm -rf /var/lib/apt/lists/*

# ======================
# Create user
# ======================
ENV BASE_USER_DIR=/home/bigdata
RUN useradd -m -d $BASE_USER_DIR -s /bin/bash -p "$(openssl passwd -1 12345)" bigdata && \
    echo "bigdata ALL=NOPASSWD:/usr/sbin/service ssh start" >> /etc/sudoers
WORKDIR /home/bigdata

COPY entrypoint.sh /usr/local/bin/
RUN chmod 755 /usr/local/bin/entrypoint.sh

# ======================
# Install Hadoop
# ======================
USER bigdata
RUN mkdir hadoop && \
    wget -q -P /home/bigdata/sources $HADOOP_URL/hadoop-$HADOOP_VERSION/hadoop-$HADOOP_VERSION.tar.gz && \
    tar -xf sources/hadoop-$HADOOP_VERSION.tar.gz --directory hadoop --strip-components 1 && \
    rm -rf sources hadoop/share/doc

ENV HADOOP_HOME=$BASE_USER_DIR/hadoop
ENV HADOOP_CONF_DIR=$HADOOP_HOME/etc/hadoop
ENV PATH=$HADOOP_HOME/bin:$HADOOP_HOME:$PATH
RUN echo "export JAVA_HOME=/usr/lib/jvm/java-8-openjdk-amd64" >> $HADOOP_CONF_DIR/hadoop-env.sh

# Copy hadoop configuration files
COPY --chown=bigdata:bigdata ["config/hdfs", "config/yarn", "config/mapreduce", "$HADOOP_CONF_DIR/"]

ENTRYPOINT ["tini", "--", "/usr/local/bin/entrypoint.sh"]
