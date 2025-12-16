FROM bitnami/spark:3.5.0

USER root

RUN apt-get update && apt-get install -y \
    curl \
    unixodbc-dev \
    && rm -rf /var/lib/apt/lists/*

RUN mkdir -p /opt/spark/jars && \
    curl -L -o /opt/spark/jars/mysql-connector-java.jar \
    https://repo1.maven.org/maven2/com/mysql/mysql-connector-j/8.2.0/mysql-connector-j-8.2.0.jar && \
    curl -L -o /opt/spark/jars/mssql-jdbc.jar \
    https://repo1.maven.org/maven2/com/microsoft/sqlserver/mssql-jdbc/12.4.2.jre11/mssql-jdbc-12.4.2.jre11.jar

COPY spark/jobs /opt/spark/jobs

RUN pip install --no-cache-dir \
    pyspark==3.5.0 \
    pymysql==1.1.0 \
    pyodbc==5.0.1

USER 1001

WORKDIR /opt/spark/jobs
