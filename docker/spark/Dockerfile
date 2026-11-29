# Image unique pour le Master, les Workers et Jupyter : le driver (Jupyter) et
# les executors (Workers) doivent utiliser la meme version de Python et de Spark.
FROM apache/spark:3.5.3

USER root

# Connecteur Kafka (versions alignees sur Spark 3.5.3)
ADD --chmod=644 https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar /opt/spark/jars/
ADD --chmod=644 https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar /opt/spark/jars/
ADD --chmod=644 https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar /opt/spark/jars/
ADD --chmod=644 https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar /opt/spark/jars/

# Acces S3A vers MinIO (Spark 3.5 embarque Hadoop 3.3.4)
ADD --chmod=644 https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar /opt/spark/jars/
ADD --chmod=644 https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar /opt/spark/jars/

# Delta Lake (Partie 5) : la serie 3.2 cible Spark 3.5
ADD --chmod=644 https://repo1.maven.org/maven2/io/delta/delta-spark_2.12/3.2.1/delta-spark_2.12-3.2.1.jar /opt/spark/jars/
ADD --chmod=644 https://repo1.maven.org/maven2/io/delta/delta-storage/3.2.1/delta-storage-3.2.1.jar /opt/spark/jars/

# GraphFrames (Partie 6) : build dedie a Spark 3.5 / Scala 2.12
ADD --chmod=644 https://repos.spark-packages.org/graphframes/graphframes/0.8.4-spark3.5-s_2.12/graphframes-0.8.4-spark3.5-s_2.12.jar /opt/spark/jars/

# Jupyter, client Kafka du producteur et outils de visualisation
RUN python3 -m pip install --no-cache-dir \
    jupyterlab \
    "kafka-python>=2.0.3,<3" \
    numpy \
    pandas \
    pyarrow \
    matplotlib \
    networkx

# PySpark, Delta et GraphFrames importables depuis Python sans --packages
# (les modules Python de Delta et GraphFrames sont livres dans leurs jars).
ENV PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip:/opt/spark/jars/delta-spark_2.12-3.2.1.jar:/opt/spark/jars/graphframes-0.8.4-spark3.5-s_2.12.jar
ENV PYSPARK_PYTHON=python3
ENV PATH=/opt/spark/bin:/opt/spark/sbin:$PATH

# Dossier personnel utilisable par l'utilisateur spark (Jupyter, cache Ivy)
RUN mkdir -p /home/spark && chown -R 185:185 /home/spark
ENV HOME=/home/spark

USER 185
