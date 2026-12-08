import com.github.spotbugs.snom.Confidence
import com.github.spotbugs.snom.Effort
import com.github.spotbugs.snom.SpotBugsTask
import io.github.ppzxc.gradle.catalogVersion
import io.github.ppzxc.gradle.policy.SPOTBUGS_FILTER
import io.github.ppzxc.gradle.policy.SPOTBUGS_TEST_FILTER

plugins {
    java
    id("com.github.spotbugs-base")
}

spotbugs {
    toolVersion = catalogVersion("spotbugs")
    effort = Effort.MAX
    reportLevel = Confidence.LOW
    excludeFilter = rootProject.layout.projectDirectory.file(SPOTBUGS_FILTER)
}

val spotbugsMain = tasks.register<SpotBugsTask>("spotbugsMain") {
    val main = sourceSets.main
    excludeFilter = rootProject.layout.projectDirectory.file(SPOTBUGS_FILTER)
    sourceDirs.from(main.map { it.allJava.sourceDirectories })
    classDirs.from(main.map { it.output.classesDirs })
    auxClassPaths.from(main.map { it.compileClasspath })
    ignoreFailures = false
    reports {
        create("html") {
            required = true
            outputLocation = layout.buildDirectory.file("reports/spotbugs/main.html")
        }
    }
}

val spotbugsTest = tasks.register<SpotBugsTask>("spotbugsTest") {
    val test = sourceSets.test
    excludeFilter = rootProject.layout.projectDirectory.file(SPOTBUGS_TEST_FILTER)
    sourceDirs.from(test.map { it.allJava.sourceDirectories })
    classDirs.from(test.map { it.output.classesDirs })
    auxClassPaths.from(test.map { it.compileClasspath })
    ignoreFailures = false
    reports {
        create("html") {
            required = true
            outputLocation = layout.buildDirectory.file("reports/spotbugs/test.html")
        }
    }
}

tasks.check {
    dependsOn(spotbugsMain, spotbugsTest)
}
