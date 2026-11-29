# syntax=docker/dockerfile:1
# Build context: the repo root, like the worker's.
#   docker build -f api/Dockerfile .
# Multi-arch (amd64 + arm64): both base images publish arm64 variants.
FROM eclipse-temurin:21-jdk-noble AS build
WORKDIR /src
COPY api/gradlew api/settings.gradle.kts api/build.gradle.kts ./
COPY api/gradle ./gradle
RUN ./gradlew --no-daemon dependencies > /dev/null
COPY api/src ./src
# processResources puts the event and LLM schemas on the classpath from ../contracts.
COPY contracts/events /contracts/events
COPY contracts/llm /contracts/llm
RUN ./gradlew --no-daemon bootJar -x test \
 && cp build/libs/api-*.jar /app.jar

FROM eclipse-temurin:21-jre-noble
RUN apt-get update && apt-get install -y --no-install-recommends curl \
 && rm -rf /var/lib/apt/lists/* \
 && useradd --system --uid 10001 app
USER app
COPY --from=build /app.jar /app/app.jar
EXPOSE 8080
ENV JAVA_TOOL_OPTIONS="-XX:MaxRAMPercentage=65"
ENTRYPOINT ["java", "-jar", "/app/app.jar"]
