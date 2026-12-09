import io.github.ppzxc.gradle.catalogVersion
import java.util.Properties

plugins {
    id("com.diffplug.spotless")
}

val spotlessConfig = Properties().apply {
    load(providers.fileContents(layout.projectDirectory.file("config/spotless/spotless.properties")).asText.get().reader())
}
require(spotlessConfig.getProperty("formatter") == "palantir") { "Unsupported Spotless formatter" }
val spotlessTarget = requireNotNull(spotlessConfig.getProperty("target")) { "Missing Spotless target" }

spotless {
    java {
        target(spotlessTarget)
        palantirJavaFormat(catalogVersion("palantir"))
    }
}
