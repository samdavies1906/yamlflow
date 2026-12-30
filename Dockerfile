# Local Spark runtime for yamlflow: Python + Java 17 + PySpark + S3/Iceberg/JDBC jars.

# Resolve the AWS SDK modules (and their dependencies) with Maven; only the jars are kept.
FROM maven:3-eclipse-temurin-17 AS aws-sdk
ARG AWS_SDK_VERSION=2.54.17
COPY local/spark-jars/pom.xml /build/pom.xml
RUN mvn -q -B -f /build/pom.xml -Daws.sdk.version=${AWS_SDK_VERSION} \
      dependency:copy-dependencies -DincludeScope=runtime -DoutputDirectory=/out \
      -DexcludeArtifactIds=httpclient,httpcore,commons-codec,commons-logging,slf4j-api,netty-buffer,netty-codec,netty-codec-http,netty-codec-http2,netty-common,netty-handler,netty-resolver,netty-transport,netty-transport-classes-epoll,netty-transport-native-unix-common \
    && ls /out

FROM ghcr.io/astral-sh/uv:python3.12-bookworm-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends default-jre-headless procps curl ca-certificates \
    && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/default-java

# hadoop-aws must match the Hadoop inside PySpark 4.1.x (3.4.2). The AWS SDK is newer
# than Hadoop's own pin (2.29.52) because Iceberg 1.12's Glue/S3FileIO need the
# apache5 HTTP client.
ARG HADOOP_AWS_VERSION=3.4.2
ARG AWS_SDK_VERSION=2.54.17
ARG S3_ANALYTICS_VERSION=1.2.1
ARG ICEBERG_VERSION=1.12.0
ARG ICEBERG_SPARK=4.1_2.13
ARG POSTGRES_JDBC_VERSION=42.7.15
ARG MYSQL_JDBC_VERSION=9.5.0
ARG MSSQL_JDBC_VERSION=13.2.1.jre11

ENV YAMLFLOW_JARS_DIR=/opt/spark-jars

# AWS SDK: only the modules S3A and Iceberg use (~30 MB), not the 700 MB all-services
# bundle; local/spark-jars/pom.xml lists them. Libraries PySpark already ships (Netty,
# HttpClient 4, commons-codec, slf4j) are left out: Spark's own copies load first anyway.
# iceberg-aws-bundle is NOT added either: it is a second copy of the SDK.
COPY --from=aws-sdk /out/ ${YAMLFLOW_JARS_DIR}/

# One layer per large jar, so bumping a JDBC driver doesn't download Iceberg again.
ARG M=https://repo1.maven.org/maven2
RUN curl -fsSL --create-dirs -o "$YAMLFLOW_JARS_DIR/iceberg-spark-runtime-${ICEBERG_SPARK}-${ICEBERG_VERSION}.jar" \
      "$M/org/apache/iceberg/iceberg-spark-runtime-${ICEBERG_SPARK}/${ICEBERG_VERSION}/iceberg-spark-runtime-${ICEBERG_SPARK}-${ICEBERG_VERSION}.jar"
RUN set -eux; cd "$YAMLFLOW_JARS_DIR"; \
    for jar in \
      "org/apache/hadoop/hadoop-aws/${HADOOP_AWS_VERSION}/hadoop-aws-${HADOOP_AWS_VERSION}.jar" \
      "software/amazon/s3/analyticsaccelerator/analyticsaccelerator-s3/${S3_ANALYTICS_VERSION}/analyticsaccelerator-s3-${S3_ANALYTICS_VERSION}.jar" \
      "org/postgresql/postgresql/${POSTGRES_JDBC_VERSION}/postgresql-${POSTGRES_JDBC_VERSION}.jar" \
      "com/mysql/mysql-connector-j/${MYSQL_JDBC_VERSION}/mysql-connector-j-${MYSQL_JDBC_VERSION}.jar" \
      "com/microsoft/sqlserver/mssql-jdbc/${MSSQL_JDBC_VERSION}/mssql-jdbc-${MSSQL_JDBC_VERSION}.jar" \
    ; do curl -fsSLO "$M/$jar"; done; ls -la

# The venv lives outside /app so bind-mounting the source doesn't hide it.
ENV UV_PROJECT_ENVIRONMENT=/opt/venv \
    UV_LINK_MODE=copy \
    UV_COMPILE_BYTECODE=1 \
    PATH=/opt/venv/bin:$PATH \
    PYSPARK_PYTHON=/opt/venv/bin/python

WORKDIR /app
COPY pyproject.toml uv.lock README.md ./
RUN uv sync --frozen --no-install-project --extra spark --extra designer && uv cache clean

COPY src ./src
RUN uv sync --frozen --extra spark --extra designer && uv cache clean

COPY . .

CMD ["uv", "run", "yamlflow", "--help"]
