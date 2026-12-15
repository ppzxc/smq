package io.github.ppzxc.gradle.policy

import java.io.File
import java.time.LocalDate
import java.time.format.DateTimeParseException
import javax.xml.XMLConstants
import javax.xml.parsers.DocumentBuilderFactory
import org.w3c.dom.Element

data class ConfigSuppression(val path: String, val rule: String)

data class ConfigScanResult(val found: Set<ConfigSuppression>, val problems: List<String>)

object ConfigSuppressionScanner {
    private val COMPILER_SUPPRESSION = Regex("-Xep:([A-Za-z0-9_]+):(OFF|WARN)")
    private val GLOBAL_COMPILER_SUPPRESSIONS =
        listOf(
            "-XepDisableWarningsInGeneratedCode",
            "-XepAllDisabledChecksAsWarnings",
            "-XepAllSuggestionsAsWarnings",
        )

    fun scan(files: Map<String, File>, today: LocalDate): ConfigScanResult {
        val found = linkedSetOf<ConfigSuppression>()
        val problems = mutableListOf<String>()
        for ((path, file) in files) {
            if (!file.isFile) continue
            when {
                path.endsWith(".xml") -> scanPmd(path, file, found, problems)
                path.endsWith(".yaml") || path.endsWith(".yml") ->
                    if (file.name.startsWith(".trivyignore")) {
                        scanTrivy(path, file, today, found, problems)
                    } else {
                        scanQodana(path, file, found)
                    }
                path.endsWith(".cfg") -> scanCompilerConfig(path, file, found)
            }
        }
        return ConfigScanResult(found, problems)
    }

    private fun scanPmd(
        path: String,
        file: File,
        found: MutableSet<ConfigSuppression>,
        problems: MutableList<String>,
    ) {
        try {
            val factory = DocumentBuilderFactory.newInstance().apply {
                setFeature(XMLConstants.FEATURE_SECURE_PROCESSING, true)
                setFeature("http://apache.org/xml/features/disallow-doctype-decl", true)
            }
            val rules = factory.newDocumentBuilder().parse(file).getElementsByTagName("rule")
            for (index in 0 until rules.length) {
                val rule = rules.item(index) as? Element ?: continue
                val ref = rule.getAttribute("ref")
                val ruleName = ref.substringAfterLast('/').ifEmpty { rule.getAttribute("name") }
                val properties = rule.getElementsByTagName("property")
                for (propertyIndex in 0 until properties.length) {
                    val property = properties.item(propertyIndex) as? Element ?: continue
                    val name = property.getAttribute("name")
                    if (name == "violationSuppressRegex" || name == "violationSuppressXPath") {
                        found += ConfigSuppression(path, "PMD.$ruleName:$name")
                    }
                }
                val excludes = rule.getElementsByTagName("exclude")
                for (excludeIndex in 0 until excludes.length) {
                    val exclude = excludes.item(excludeIndex) as? Element ?: continue
                    val name = exclude.getAttribute("name")
                    if (name.isNotBlank()) found += ConfigSuppression(path, "PMD.$name:exclude")
                }
            }
        } catch (e: Exception) {
            problems += "$path: could not parse PMD ruleset: ${e.message}"
        }
    }

    private fun scanQodana(path: String, file: File, found: MutableSet<ConfigSuppression>) {
        var inExclude = false
        var inPaths = false
        var name = ""
        for (raw in file.readLines()) {
            val line = raw.trimEnd()
            val trimmed = line.trim()
            if (trimmed.isEmpty() || trimmed.startsWith("#")) continue
            val indent = line.indexOfFirst { !it.isWhitespace() }
            if (indent == 0) {
                inExclude = trimmed == "exclude:"
                inPaths = false
                name = ""
                continue
            }
            if (!inExclude) continue
            when {
                trimmed.startsWith("- name:") -> {
                    name = value(trimmed.removePrefix("- name:"))
                    inPaths = false
                }
                trimmed == "paths:" -> inPaths = true
                trimmed.startsWith("- ") && inPaths -> {
                    val target = value(trimmed.removePrefix("- "))
                    found += ConfigSuppression(path, "Qodana.${name.ifEmpty { "All" }}:$target")
                }
                trimmed.endsWith(":") -> inPaths = false
            }
        }
    }

    private fun scanCompilerConfig(path: String, file: File, found: MutableSet<ConfigSuppression>) {
        for (raw in file.readLines()) {
            val line = raw.substringBefore('#').trim()
            if (line.isEmpty()) continue
            val match = COMPILER_SUPPRESSION.find(line)
            if (match != null) {
                found += ConfigSuppression(path, "ErrorProne.${match.groupValues[1]}:${match.groupValues[2]}")
            }
            for (option in GLOBAL_COMPILER_SUPPRESSIONS) {
                if (line.contains(option)) found += ConfigSuppression(path, "ErrorProne:$option")
            }
        }
    }

    private fun scanTrivy(
        path: String,
        file: File,
        today: LocalDate,
        found: MutableSet<ConfigSuppression>,
        problems: MutableList<String>,
    ) {
        var entrySeen = false
        var id: String? = null
        var expiry: String? = null
        var statement = false
        var inPaths = false
        var pathsIndent = -1

        fun flush() {
            if (!entrySeen) return
            val entryId = id
            if (entryId.isNullOrBlank()) {
                problems += "$path: Trivy ignore entry needs an id"
                return
            }
            found += ConfigSuppression(path, "Trivy.$entryId")
            if (expiry.isNullOrBlank()) {
                problems += "$path: Trivy.$entryId needs expired_at"
            } else {
                try {
                    if (LocalDate.parse(expiry).isBefore(today)) {
                        problems += "$path: Trivy.$entryId expired_at $expiry has expired"
                    }
                } catch (_: DateTimeParseException) {
                    problems += "$path: Trivy.$entryId expired_at '$expiry' is not an ISO-8601 date"
                }
            }
            if (!statement) problems += "$path: Trivy.$entryId needs a statement"
        }

        fun applyLine(line: String) {
            when {
                line.startsWith("id:") -> id = value(line.substringAfter("id:"))
                line.startsWith("expired_at:") -> expiry = value(line.substringAfter("expired_at:"))
                line.startsWith("statement:") -> statement = true
            }
        }

        for (raw in file.readLines()) {
            val line = raw.trimEnd()
            val trimmed = line.trim()
            if (trimmed.isEmpty() || trimmed.startsWith("#")) continue
            val indent = line.indexOfFirst { !it.isWhitespace() }
            if (trimmed.startsWith("- ")) {
                if (inPaths && indent > pathsIndent) continue
                flush()
                entrySeen = true
                id = null
                expiry = null
                statement = false
                inPaths = false
                applyLine(trimmed.removePrefix("- ").trim())
            } else {
                if (inPaths && indent <= pathsIndent) inPaths = false
                if (trimmed == "paths:") {
                    inPaths = true
                    pathsIndent = indent
                    continue
                }
                applyLine(trimmed)
            }
        }
        flush()
    }

    private fun value(raw: String) = raw.trim().trim('"', '\'')
}
