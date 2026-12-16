FROM python:3.12-slim-bookworm AS dependencies
COPY requirements.txt /tmp/
RUN pip install --no-cache-dir --prefix=/install -r /tmp/requirements.txt

FROM python:3.12-slim-bookworm AS model
COPY --from=dependencies /install /usr/local
WORKDIR /lab
COPY app/ app/
USER 65532:65532
EXPOSE 8080
CMD ["python", "-m", "app.server"]

FROM apache/spark:3.5.3-python3 AS spark
USER root
ADD --chmod=644 https://repo.maven.apache.org/maven2/io/delta/delta-spark_2.12/3.2.1/delta-spark_2.12-3.2.1.jar /opt/spark/jars/
ADD --chmod=644 https://repo.maven.apache.org/maven2/io/delta/delta-storage/3.2.1/delta-storage-3.2.1.jar /opt/spark/jars/
COPY --from=dependencies /install/lib/python3.12/site-packages/ /opt/python/
ENV PYTHONPATH=/opt/python JAVA_TOOL_OPTIONS="-XX:+UseContainerSupport -XX:MaxRAMPercentage=75"
COPY --chmod=755 spark/ /opt/spark/work-dir/
COPY data/hourly.csv.gz /opt/spark/work-dir/
RUN mkdir -p /opt/spark/ivy && chown 185 /opt/spark/ivy
USER 185

FROM spark AS spark-gpu
USER root
ADD --chmod=644 https://repo.maven.apache.org/maven2/com/nvidia/rapids-4-spark_2.12/25.02.0/rapids-4-spark_2.12-25.02.0.jar /opt/spark/jars/
USER 185

FROM maven:3.9.11-eclipse-temurin-17 AS flink-build
WORKDIR /build
COPY flink/pom.xml .
COPY flink/src src
RUN --mount=type=cache,target=/root/.m2 mvn -B -q package

FROM flink:1.20.1-scala_2.12-java17 AS flink
COPY --from=flink-build /build/target/taxi-stream-1.0.jar /opt/flink/usrlib/

FROM docker:28-cli AS lab
ARG TARGETARCH
RUN apk add --no-cache bash curl python3 \
    && curl --retry 3 --connect-timeout 30 -fsSL "https://kind.sigs.k8s.io/dl/v0.27.0/kind-linux-${TARGETARCH}" -o /usr/local/bin/kind \
    && curl --retry 3 --connect-timeout 30 -fsSL "https://dl.k8s.io/release/v1.32.2/bin/linux/${TARGETARCH}/kubectl" -o /usr/local/bin/kubectl \
    && curl --retry 3 --connect-timeout 30 -fsSL "https://get.helm.sh/helm-v3.17.3-linux-${TARGETARCH}.tar.gz" -o /tmp/helm.tgz \
    && tar -xzf /tmp/helm.tgz -C /tmp \
    && mv "/tmp/linux-${TARGETARCH}/helm" /usr/local/bin/helm \
    && rm -rf /tmp/helm.tgz "/tmp/linux-${TARGETARCH}" \
    && chmod +x /usr/local/bin/kind /usr/local/bin/kubectl /usr/local/bin/helm
WORKDIR /lab
COPY . .
ENV KUBECONFIG=/state/kubeconfig
ENTRYPOINT ["bash", "scripts/bootstrap.sh"]
