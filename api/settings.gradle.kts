plugins {
    // Lets Gradle download a JDK 21 toolchain when the machine has a different JDK.
    id("org.gradle.toolchains.foojay-resolver-convention") version "1.0.0"
}

rootProject.name = "api"
