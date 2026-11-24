ARG MAVEN_IMAGE=maven:3.9-eclipse-temurin-21
ARG JAVA_IMAGE=eclipse-temurin:21-jre-jammy
FROM ${MAVEN_IMAGE} AS build
WORKDIR /src
COPY pom.xml LICENSE NOTICE ./
COPY build/ ./build/
COPY connectors/ ./connectors/
COPY sync-app/ ./sync-app/
RUN --mount=type=cache,id=rivomesh-maven,target=/root/.m2/repository \
    mvn -B -s build/settings.xml -DskipTests package

FROM ${JAVA_IMAGE} AS runtime
WORKDIR /app
RUN groupadd --gid 10001 rivomesh && useradd --uid 10001 --gid 10001 --no-create-home rivomesh \
    && mkdir -p /app/data/tasks /app/data/controller /app/config \
    && chown -R 10001:10001 /app
COPY --chown=10001:10001 deploy/container-platform.yml /app/config/platform.yml
USER 10001:10001
EXPOSE 8080
HEALTHCHECK --interval=30s --timeout=5s --start-period=20s --retries=3 CMD ["java", "-cp", "/app/rivomesh.jar", "io.github.rivomesh.platform.Healthcheck"]
ENTRYPOINT ["java", "-jar", "/app/rivomesh.jar"]
CMD ["serve", "/app/config/platform.yml"]


FROM runtime AS development
COPY --from=application --chown=10001:10001 /rivomesh.jar /app/rivomesh.jar

FROM runtime AS release
COPY --from=build --chown=10001:10001 /src/sync-app/target/rivomesh-app-0.1.0-SNAPSHOT.jar /app/rivomesh.jar
