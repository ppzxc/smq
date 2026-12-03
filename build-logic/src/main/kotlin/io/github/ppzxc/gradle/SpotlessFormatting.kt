package io.github.ppzxc.gradle

import com.diffplug.gradle.spotless.SpotlessExtension
import java.util.Properties
import org.gradle.api.Project

internal fun configureSpotlessFormatting(project: Project) {
    val spotlessConfig = Properties().apply {
        load(project.providers.fileContents(project.layout.projectDirectory.file("config/spotless/spotless.properties")).asText.get().reader())
    }
    require(spotlessConfig.getProperty("formatter") == "palantir") { "Unsupported Spotless formatter" }
    val spotlessTarget = requireNotNull(spotlessConfig.getProperty("target")) { "Missing Spotless target" }
    project.extensions.configure(SpotlessExtension::class.java) {
        java {
            target(spotlessTarget)
            palantirJavaFormat(catalogVersion(project, "palantir"))
        }
    }
}
