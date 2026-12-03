FROM bigdata/spark:v3.5.10

LABEL maintainer="Sergei Usovik <usovik@bmstu.ru>"

USER 0
RUN apt-get update && apt-get install -y --no-install-recommends dnsutils && rm -rf /var/lib/apt/lists/*

ENV PATH="$SPARK_HOME/bin:${PATH}"

COPY ["./start-spark.sh", "./stop-spark.sh", "/opt/"]
RUN chmod 755 /opt/start-spark.sh /opt/stop-spark.sh
