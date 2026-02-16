# Apache_Spark_AWS

# Paso 1 VPC y Grupos de seguridad

Lo primero sera crear una nueva vpc con al menos 2 subredes, una publica y otra privada, despues crearemos un grupo de seguridad para la nueva vpc que contendra por defecto las reglas de salida, mientras que las reglas de entrada añadiremos estas reglas:

| Ip version | Type       | Protocol | Port Range | Source      |
|------------|------------|----------|------------|-------------|
| IPv4       | Custom TCP | TCP      | 8080       | 0.0.0.0/0   |
| IPv4       | SSH        | TCP      | 22         | 0.0.0.0/0   |
| IPv4       | All TCP    | TCP      | 0 - 65535  | 10.0.0.0/24 |


<img src="https://github.com/chemi600/Apache_Spark_AWS/blob/main/Images/security_groups.png?raw=true"/>

# Paso 2 Construir la imagen de docker

Ahora lanzaremos un instancia de ec2, le asignaremos la vpc que creamos y el tipo de instancia sera t2.medium, le asignamos a la subred publica y nombraremos a esta instancia submit.
Una vez lanzada nos conectaremos a la ec2 por ssh o por el navegador y nos instalamos docker, en este enlace explica como https://docs.aws.amazon.com/es_es/serverless-application-model/latest/developerguide/install-docker.html

Creamos tambien la carpeta resources y añadimos ahí el archivo de spark con hadoop, tiene que ser la version de spark 3.4.1 con hadoop https://archive.apache.org/dist/spark/spark-3.4.1/spark-3.4.1-bin-hadoop3.tgz.

Luego creamos la carpeta scripts y añadimos el script `start-spark.sh`
Una vez instalado, copiamos el Dockerfile y ejecutamos `docker build -t spark_boto .`. Esto nos creara la imagen.

<img src="https://github.com/chemi600/Apache_Spark_AWS/blob/main/Images/docker_images.png?raw=true"/>

# Paso 3 Crear AMIs

Para facilitarnos la replicacion de los nodos crearemos una AMI a partir la ec2 con la imagen de spark que creamos.

<img src="https://github.com/chemi600/Apache_Spark_AWS/blob/main/Images/AMIs.png?raw=true"/>

# Paso 4 Crear los nodos

Ahora con la AMI creada lanzamos los 3 workers y el master con esa AMI, el tipo de instancia sera la misma y la subred para los workers sera la privada y para el master la publica, luego en user data añadiremos los scripts que se ejecutaran al lanzar la instancia, cada maquina tiene un script diferente y habra que cambiar la ip en funcion de la cual le asignemos.

Una vez lanzado ya tendremo la arquitectura de spark montada, para acceder al master webUi pondremos la ip publica del master en el navegador y el puerto 8080.

<img src="https://github.com/chemi600/Apache_Spark_AWS/blob/main/Images/instances.png?raw=true"/>

# Paso 5 Crear el bucket y subir los csv

Iremos al s3 y crearemos el bucket que usaremos para guardar los csv y los resultados.
Una vez creado en la terminal de la ec2 submit o cualquiera configuraremos la creedenciales de aws a traves del comando `aws configure` nos pedira unas claves que podremos encontrar en el laboratorio. Despues nos instalaremos boto3 con el comando `pip install boto3`.

Una vez configurada las creedenciales e instalado boto3 ejecutamos el script de python `generar_y_subir_s3_comercio360.py` le pasaremos como argumento el nombre del bucket y nos subira los archivos.

<img src="https://github.com/chemi600/Apache_Spark_AWS/blob/main/Images/s3_data.png?raw=true"/>

# Paso 6 Asignar IAM Role a los ec2
Ahora asignaremos a cada maquina un IAM role, en este caso LabInstanceProfile, con los que tendremos permisos para leer y escribir en el bucket.

# Paso 6 Lanzar los josbs

Cuando tengamos la arquitectura montada y los datos subidos a s3, nos conectaremos a la terminal de nodo submit y ejecutaremos un contenedor con la imagen de spark, despues accederemos a la terminal del contenedor creado `docker exec -it <id_contenedor> sh`, una vez dentro lanzaremos el comando `spark-submit --deploy-mode client --master spark://<ip_master> --packages org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 <archivo.py>`.

<img src="https://github.com/chemi600/Apache_Spark_AWS/blob/main/Images/webUi.png?raw=true"/>


Esto nos lanzara un job y nos descargara los jars necesarios para su funcionamiento, al terminar escribira los resultados en el bucket.

<img src="https://github.com/chemi600/Apache_Spark_AWS/blob/main/Images/s3_result.png?raw=true"/>