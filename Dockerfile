ARG MAVEN_IMAGE=maven:3.9-eclipse-temurin-21
ARG JAVA_IMAGE=eclipse-temurin:21-jre-jammy
FROM ${MAVEN_IMAGE} AS build
WORKDIR /src
COPY pom.xml LICENSE NOTICE ./
COPY build/ ./build/
COPY connector-api/ ./connector-api/
COPY connectors/ ./connectors/
COPY docs/en/ ./docs/en/
COPY docs/zh-CN/ ./docs/zh-CN/
COPY runtime/ ./runtime/
RUN --mount=type=cache,id=rivomesh-maven,target=/root/.m2/repository \
    ./build/maven -B -s build/settings.xml -Dmaven.test.skip=true package \
    && set -- runtime/target/rivomesh-app-*.jar \
    && test "$#" -eq 1 && cp "$1" /src/rivomesh.jar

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

FROM development AS development-qualified
COPY --from=application /matrix.json /app/qualification.json
ARG MATRIX_SHA256
ENV JDK_JAVA_OPTIONS="-Drivomesh.qualification.matrix=/app/qualification.json -Drivomesh.qualification.sha256=${MATRIX_SHA256}"

# Local console preview only. Keep the qualified runtime and matrix byte-identical.
FROM development-qualified AS development-qualified-ui
COPY --from=application --chown=10001:10001 /app.js /app/ui/console/app.js

FROM runtime AS release
COPY --from=build --chown=10001:10001 /src/rivomesh.jar /app/rivomesh.jar
