package io.github.ppzxc.gradle

import com.github.spotbugs.snom.Confidence
import com.github.spotbugs.snom.Effort
import com.github.spotbugs.snom.SpotBugsExtension
import com.github.spotbugs.snom.SpotBugsTask
import io.github.ppzxc.gradle.policy.SPOTBUGS_FILTER
import io.github.ppzxc.gradle.policy.SPOTBUGS_TEST_FILTER
import org.gradle.api.Project
import org.gradle.api.tasks.SourceSetContainer

internal fun configureSpotBugs(project: Project) {
    project.pluginManager.apply("com.github.spotbugs-base")
    project.extensions.configure(SpotBugsExtension::class.java) {
        toolVersion.set(catalogVersion(project, "spotbugs"))
        effort.set(Effort.MAX)
        reportLevel.set(Confidence.LOW)
        excludeFilter.set(project.rootProject.file(SPOTBUGS_FILTER))
    }

    val main = project.extensions.getByType(SourceSetContainer::class.java).named("main")
    val spotbugsMain = project.tasks.register("spotbugsMain", SpotBugsTask::class.java) {
        excludeFilter.set(project.rootProject.layout.projectDirectory.file(SPOTBUGS_FILTER))
        sourceDirs.from(main.map { it.allJava.sourceDirectories })
        classDirs.from(main.map { it.output.classesDirs })
        auxClassPaths.from(main.map { it.compileClasspath })
        setIgnoreFailures(false)
        reports {
            create("html") {
                required.set(true)
                outputLocation.set(project.layout.buildDirectory.file("reports/spotbugs/main.html"))
            }
        }
    }
    val testSet = project.extensions.getByType(SourceSetContainer::class.java).named("test")
    val spotbugsTest = project.tasks.register("spotbugsTest", SpotBugsTask::class.java) {
        excludeFilter.set(project.rootProject.layout.projectDirectory.file(SPOTBUGS_TEST_FILTER))
        sourceDirs.from(testSet.map { it.allJava.sourceDirectories })
        classDirs.from(testSet.map { it.output.classesDirs })
        auxClassPaths.from(testSet.map { it.compileClasspath })
        ignoreFailures = false
        reports {
            create("html") {
                required.set(true)
                outputLocation.set(project.layout.buildDirectory.file("reports/spotbugs/test.html"))
            }
        }
    }
    project.tasks.named("check").configure { dependsOn(spotbugsMain, spotbugsTest) }
}
