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
    implementation("com.diffplug.spotless:spotless-plugin-gradle:8.12.0")
    implementation("com.vanniktech:gradle-maven-publish-plugin:0.37.0")
    implementation("org.jetbrains.qodana:plugin:2026.3.1")
    implementation("info.solidsoft.gradle.pitest:gradle-pitest-plugin:1.19.0")
    implementation("me.champeau.gradle:japicmp-gradle-plugin:0.4.6")
    implementation(kotlin("compiler-embeddable", embeddedKotlinVersion))
    implementation(libs.pmd.java)

    testImplementation(platform("org.junit:junit-bom:6.1.3"))
    testImplementation("org.junit.jupiter:junit-jupiter")
    testImplementation(kotlin("test-junit5"))
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

tasks.test { useJUnitPlatform() }
