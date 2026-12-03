#!/bin/bash
# Run SparkPi (Scala) and Pi (Python) on Kubernetes
$SPARK_HOME/bin/spark-submit \
    --master k8s://https://127.0.0.1:6443 \
    --deploy-mode cluster \
    --name spark-pi \
    --class org.apache.spark.examples.SparkPi \
    --conf spark.executor.instances=3 \
    --conf spark.kubernetes.container.image=bigdata/spark:v3.5.10 \
    --conf spark.kubernetes.container.image.pullPolicy=IfNotPresent \
    --conf spark.kubernetes.namespace=spark \
    --conf spark.kubernetes.authenticate.driver.serviceAccountName=spark-serviceaccount \
    local:///opt/spark/examples/jars/spark-examples_2.12-3.5.10.jar 1000

$SPARK_HOME/bin/spark-submit \
    --master k8s://https://127.0.0.1:6443 \
    --deploy-mode cluster \
    --name pyspark-pi \
    --conf spark.executor.instances=2 \
    --conf spark.kubernetes.container.image=bigdata/spark-py:v3.5.10 \
    --conf spark.kubernetes.namespace=spark \
    --conf spark.kubernetes.authenticate.driver.serviceAccountName=spark-serviceaccount \
    local:///opt/spark/examples/src/main/python/pi.py 100
