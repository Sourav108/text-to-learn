# syntax=docker/dockerfile:1
# Build context: the repo root, like the worker's.
#   docker build -f api/Dockerfile .
# Multi-arch (amd64 + arm64): both base images publish arm64 variants.
FROM eclipse-temurin:21-jdk-noble AS build
WORKDIR /src

# Every Gradle step downloads from Maven Central / the Gradle plugin portal, which rate-limit
# (HTTP 429) busy runner IPs. Two defences:
# - The Gradle home (wrapper distribution + dependency cache) is a BuildKit cache mount, id
#   gradle-api: reused across local builds, and restored between CI runs by deploy.yml
#   (actions/cache + buildkit-cache-dance), so a warm build downloads nothing.
# - Each Gradle step is retried up to 5 times with a growing pause (30s, 60s, ...); what an
#   attempt already downloaded stays in the cache mount, so a retry only fetches the rest.
ENV GRADLE_USER_HOME=/gradle-home
COPY --chmod=755 <<'EOF' /usr/local/bin/gradle-retry
#!/bin/sh
# gradle-retry <gradle args...>: ./gradlew with retries, for transient download failures.
attempts=${GRADLE_RETRY_ATTEMPTS:-5}
i=1
while true; do
  ./gradlew --no-daemon "$@" && exit 0
  [ "$i" -ge "$attempts" ] && { echo "gradle-retry: failed after $attempts attempts" >&2; exit 1; }
  pause=$((i * ${GRADLE_RETRY_PAUSE:-30}))
  echo "gradle-retry: attempt $i of $attempts failed, retrying in ${pause}s" >&2
  sleep "$pause"
  i=$((i + 1))
done
EOF

COPY api/gradlew api/settings.gradle.kts api/build.gradle.kts ./
COPY api/gradle ./gradle
RUN --mount=type=cache,id=gradle-api,target=/gradle-home \
    gradle-retry dependencies > /dev/null
COPY api/src ./src
# processResources puts the event and LLM schemas on the classpath from ../contracts.
COPY contracts/events /contracts/events
COPY contracts/llm /contracts/llm
RUN --mount=type=cache,id=gradle-api,target=/gradle-home \
    gradle-retry bootJar -x test \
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
