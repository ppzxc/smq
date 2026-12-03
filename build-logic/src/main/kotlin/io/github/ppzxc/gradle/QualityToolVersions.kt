package io.github.ppzxc.gradle

import org.gradle.api.Project
import org.gradle.api.artifacts.VersionCatalogsExtension

internal fun catalogVersion(project: Project, alias: String): String =
    project.extensions.getByType(VersionCatalogsExtension::class.java).named("libs").findVersion(alias).get().requiredVersion
