plugins { java }
group = "io.github.ppzxc"
repositories { mavenCentral() }
dependencies {
    implementation(libs.pmd.java)
    testImplementation(platform("org.junit:junit-bom:6.1.3"))
    testImplementation("org.junit.jupiter:junit-jupiter")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}
tasks.test { useJUnitPlatform() }
