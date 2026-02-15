#!/bin/bash
yum update -y

# Asegurarse de que docker esta arrancado
systemctl enable docker
systemctl start docker

# Esperar a que docker este listo
sleep 10

docker run -d --name spark_worker_c --network host -v /home/ec2-user/docker_files/apps:/opt/spark-apps -v /home/ec2-user/docker_files/data:/opt/spark-data -v ~/.aws:/root/.aws -e SPARK_MASTER=spark://10.0.0.11:7077 -e SPARK_WORKER_CORES=1 -e SPARK_WORKER_MEMORY=2G -e SPARK_DRIVER_MEMORY=2G -e SPARK_EXECUTOR_MEMORY=2G -e SPARK_LOCAL_IP=10.0.0.133 -e SPARK_WORKLOAD=worker --restart=always spark_boto