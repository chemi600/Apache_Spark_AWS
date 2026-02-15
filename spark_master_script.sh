#!/bin/bash
yum update -y

# Asegurarse de que docker está arrancado
systemctl enable docker
systemctl start docker

# Esperar a que docker esté listo
sleep 10

docker run -d --name spark_master --network host -v /home/ec2-user/docker_files/apps:/opt/spark-apps -v /home/ec2-user/docker_files/data:/opt/spark-data  -v ~/.aws:/root/.aws -e SPARK_LOCAL_IP=10.0.0.11 -e SPARK_WORKLOAD=master --restart always spark_boto
