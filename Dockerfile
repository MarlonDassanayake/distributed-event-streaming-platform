# syntax=docker/dockerfile:1.7
# Multi-stage build for the broker and benchmark images.

FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/root/.m2 mvn -q -DskipTests package

FROM eclipse-temurin:21-jre AS broker
WORKDIR /app
COPY --from=build /src/broker/target/streaming-platform-broker-*-all.jar /app/streaming-platform-broker.jar
ENV JAVA_OPTS="-Xms1g -Xmx1g -XX:+AlwaysPreTouch"
EXPOSE 9092 9394
ENTRYPOINT ["sh", "-c", "exec java $JAVA_OPTS -jar /app/streaming-platform-broker.jar"]

FROM eclipse-temurin:21-jre AS bench
WORKDIR /app
COPY --from=build /src/benchmark/target/streaming-platform-benchmark-*-all.jar /app/streaming-platform-benchmark.jar
ENV JAVA_OPTS="-Xms2g -Xmx2g"
ENTRYPOINT ["sh", "-c", "exec java $JAVA_OPTS -jar /app/streaming-platform-benchmark.jar \"$@\"", "--"]
