package io.github.ppzxc.gradle

import org.gradle.api.Plugin
import org.gradle.api.Project

@Suppress("unused")
class JavaQualityPlugin : Plugin<Project> {
    override fun apply(project: Project) {
        project.pluginManager.apply("net.ltgt.errorprone")
        project.pluginManager.apply("com.diffplug.spotless")
        project.pluginManager.apply("pmd")
        configurePolicyExceptions(project)
        configurePmd(project)
        configureSpotBugs(project)
        configureCompilerChecks(project)
        configureSpotlessFormatting(project)
    }
}
