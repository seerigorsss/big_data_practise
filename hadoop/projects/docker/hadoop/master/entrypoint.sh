#!/bin/bash

echo "Start SSH service"
sudo service ssh start

echo "Start Hadoop daemons"
hdfs --daemon start namenode
hdfs --daemon start secondarynamenode
yarn --daemon start resourcemanager
mapred --daemon start historyserver

if [ -d "$HOME/data" ]; then
    # Wait for datanodes to register and namenode to leave safe mode
    hdfs dfsadmin -safemode wait > /dev/null 2>&1
    sleep 10
    echo "Copy files to HDFS"
    hdfs dfs -copyFromLocal $HOME/data / && echo "Files copied"
fi

echo "The entrypoint script is completed"

tail -f /dev/null
