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

fun registerSpotBugs(name: String, sourceSet: Provider<SourceSet>, filterPath: String, reportPath: String) =
    tasks.register<SpotBugsTask>(name) {
        excludeFilter = rootProject.layout.projectDirectory.file(filterPath)
        sourceDirs.from(sourceSet.map { it.allJava.sourceDirectories })
        classDirs.from(sourceSet.map { it.output.classesDirs })
        auxClassPaths.from(sourceSet.map { it.compileClasspath })
        ignoreFailures = false
        reports {
            create("html") {
                required = true
                outputLocation = layout.buildDirectory.file(reportPath)
            }
        }
    }

val spotbugsMain = registerSpotBugs("spotbugsMain", sourceSets.main, SPOTBUGS_FILTER, "reports/spotbugs/main.html")
val spotbugsTest = registerSpotBugs("spotbugsTest", sourceSets.test, SPOTBUGS_TEST_FILTER, "reports/spotbugs/test.html")

tasks.check {
    dependsOn(spotbugsMain, spotbugsTest)
}
