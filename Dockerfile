FROM gradle:8.14.3-jdk17 AS build
USER gradle
WORKDIR /home/gradle/project
COPY --chown=gradle:gradle . .
RUN gradle --no-daemon :api:bootJar \
    && find api/build/libs -maxdepth 1 -name '*.jar' ! -name '*-plain.jar' -exec cp {} /tmp/eventmesh.jar \; \
    && test -s /tmp/eventmesh.jar

FROM eclipse-temurin:17-jre-jammy
RUN apt-get update && apt-get install -y --no-install-recommends curl \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 10001 eventmesh && useradd --uid 10001 --gid 10001 --no-create-home eventmesh
WORKDIR /app
COPY --from=build --chown=10001:10001 /tmp/eventmesh.jar /app/eventmesh.jar
USER 10001:10001
EXPOSE 8080
ENTRYPOINT ["java", "-jar", "/app/eventmesh.jar"]
