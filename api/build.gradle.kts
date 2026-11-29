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
    implementation("org.springframework.boot:spring-boot-starter-jdbc")
    implementation("org.springframework.boot:spring-boot-starter-flyway")
    implementation("org.springframework.boot:spring-boot-starter-security-oauth2-resource-server")
    implementation("org.flywaydb:flyway-database-postgresql")
    runtimeOnly("org.postgresql:postgresql")

    testImplementation(platform(SpringBootPlugin.BOM_COORDINATES))
    testImplementation("org.springframework.boot:spring-boot-starter-test")
    testImplementation("org.springframework.boot:spring-boot-testcontainers")
    testImplementation("org.testcontainers:testcontainers-postgresql")
    // Validates the stub output and the worker client requests against contracts/ (test-only).
    testImplementation("com.networknt:json-schema-validator:3.0.9")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

tasks.withType<JavaCompile>().configureEach {
    options.compilerArgs.addAll(listOf("-Xlint:all", "-Werror"))
}

tasks.test {
    useJUnitPlatform()
    // Tests read the shared schemas straight from the repo; nothing is copied.
    systemProperty("contracts.dir", rootProject.projectDir.resolve("../contracts").canonicalPath)
    inputs.dir("../contracts/llm")
    inputs.dir("../contracts/examples/llm")
    inputs.dir("../contracts/http")
    inputs.dir("../contracts/events")
    inputs.dir("../contracts/examples/http")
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
