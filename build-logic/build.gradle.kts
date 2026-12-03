plugins {
    `kotlin-dsl`
}

repositories {
    gradlePluginPortal()
    mavenCentral()
}

dependencies {
    implementation("com.github.spotbugs.snom:spotbugs-gradle-plugin:6.5.15")
    implementation("net.ltgt.gradle:gradle-errorprone-plugin:5.2.0")
    implementation("net.ltgt.gradle:gradle-nullaway-plugin:3.3.0")
    implementation("com.diffplug.spotless:spotless-plugin-gradle:8.12.0")
    implementation(kotlin("compiler-embeddable", embeddedKotlinVersion))

    testImplementation(platform("org.junit:junit-bom:6.1.3"))
    testImplementation("org.junit.jupiter:junit-jupiter")
    testImplementation(kotlin("test-junit5"))
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

tasks.test { useJUnitPlatform() }

gradlePlugin {
    plugins {
        register("javaQuality") {
            id = "smq.java-quality"
            implementationClass = "io.github.ppzxc.gradle.JavaQualityPlugin"
        }
    }
}
