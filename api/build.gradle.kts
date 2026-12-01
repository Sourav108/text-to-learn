import org.springframework.boot.gradle.plugin.SpringBootPlugin

plugins {
    java
    id("org.springframework.boot") version "4.2.0"
    id("com.diffplug.spotless") version "8.12.0"
}

group = "io.github.sourav108"
version = "0.0.1-SNAPSHOT"

java {
    toolchain {
        languageVersion = JavaLanguageVersion.of(21)
    }
}

repositories {
    mavenCentral()
}

dependencies {
    implementation(platform(SpringBootPlugin.BOM_COORDINATES))
    implementation("org.springframework.boot:spring-boot-starter-webmvc")
    implementation("org.springframework.boot:spring-boot-starter-actuator")
    // /actuator/prometheus for the k8s Prometheus (on the management port there, never via ingress).
    runtimeOnly("io.micrometer:micrometer-registry-prometheus")
    implementation("org.springframework.boot:spring-boot-starter-jdbc")
    implementation("org.springframework.boot:spring-boot-starter-flyway")
    implementation("org.springframework.boot:spring-boot-starter-security-oauth2-resource-server")
    implementation("org.springframework.boot:spring-boot-starter-kafka")
    // Per-user rate limiting (token bucket in a Lua script) and the Redis health indicator.
    implementation("org.springframework.boot:spring-boot-starter-data-redis")
    // Validates consumed Kafka events against contracts/events (on the classpath, see processResources).
    implementation("com.networknt:json-schema-validator:3.0.9")
    implementation("org.flywaydb:flyway-database-postgresql")
    // GET /lessons/{id}/pdf: OpenPDF (LGPL/MPL) with the Liberation TTFs (Latin, Greek, Cyrillic).
    implementation("com.github.librepdf:openpdf:3.0.6")
    implementation("com.github.librepdf:openpdf-fonts-extra:3.0.6")
    runtimeOnly("org.postgresql:postgresql")

    testImplementation(platform(SpringBootPlugin.BOM_COORDINATES))
    testImplementation("org.springframework.boot:spring-boot-starter-test")
    testImplementation("org.springframework.boot:spring-boot-testcontainers")
    testImplementation("org.testcontainers:testcontainers-postgresql")
    testImplementation("org.testcontainers:testcontainers-kafka")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

tasks.withType<JavaCompile>().configureEach {
    options.compilerArgs.addAll(listOf("-Xlint:all", "-Werror"))
}

// contracts/ is the single source of the schemas: the API reads events and LLM schemas from its
// classpath (contracts/events/..., contracts/llm/...). Nothing is copied into src/.
tasks.processResources {
    from("../contracts") {
        include("events/**/*.schema.json", "llm/**/*.schema.json")
        into("contracts")
    }
}

tasks.test {
    useJUnitPlatform()
    // Tests read the shared schemas straight from the repo; nothing is copied.
    systemProperty("contracts.dir", rootProject.projectDir.resolve("../contracts").canonicalPath)
    inputs.dir("../contracts/llm")
    inputs.dir("../contracts/examples/llm")
    inputs.dir("../contracts/events")
    inputs.dir("../contracts/examples/events")
    // The integration tests create topics from the same declaration as compose and k8s.
    systemProperty("topics.file", rootProject.projectDir.resolve("../deploy/kafka/topics.txt").canonicalPath)
    inputs.file("../deploy/kafka/topics.txt")
}

spotless {
    java {
        googleJavaFormat("2.0.0")
        removeUnusedImports()
        trimTrailingWhitespace()
        endWithNewline()
    }
    kotlinGradle {
        target("*.gradle.kts")
        trimTrailingWhitespace()
        endWithNewline()
    }
}

// `./gradlew check` runs lint (spotlessCheck) and tests.
tasks.check {
    dependsOn(tasks.spotlessCheck)
}
