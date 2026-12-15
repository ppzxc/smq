package io.github.ppzxc.gradle.policy

import java.io.File
import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.time.LocalDate
import java.time.format.DateTimeParseException
import javax.xml.XMLConstants
import javax.xml.parsers.DocumentBuilderFactory
import org.w3c.dom.Element

data class ConfigSuppression(val path: String, val rule: String)

data class ConfigScanResult(val found: Set<ConfigSuppression>, val problems: List<String>)

object ConfigSuppressionScanner {
    private val COMPILER_SUPPRESSION = Regex("-Xep:([A-Za-z0-9_]+):(OFF|WARN)")
    private val EXCLUDED_PATHS = Regex("-XepExcludedPaths:(.*)")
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
                        scanQodana(path, file, found, problems)
                    }
                path.endsWith(".cfg") -> scanCompilerConfig(path, file, found, problems)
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
                        val value = property.getAttribute("value").ifEmpty { property.textContent.trim() }
                        found += ConfigSuppression(path, scopedRule("PMD.$ruleName:$name", value))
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

    private fun scanQodana(
        path: String,
        file: File,
        found: MutableSet<ConfigSuppression>,
        problems: MutableList<String>,
    ) {
        var inExclude = false
        var entryIndent = -1
        var inPaths = false
        var pathsIndent = -1
        var entrySeen = false
        var name = ""
        val paths = mutableListOf<String>()

        fun flush() {
            if (!entrySeen) return
            when {
                name.isBlank() -> problems += "$path: Qodana exclude entry needs a name"
                paths.isEmpty() -> problems += "$path: Qodana exclude '$name' needs paths"
                else -> paths.forEach { found += ConfigSuppression(path, "Qodana.$name:$it") }
            }
            entrySeen = false
            name = ""
            paths.clear()
            inPaths = false
            pathsIndent = -1
        }

        for (raw in file.readLines()) {
            val line = raw.trimEnd()
            val trimmed = line.trim()
            if (trimmed.isEmpty() || trimmed.startsWith("#")) continue
            val indent = line.indexOfFirst { !it.isWhitespace() }
            if (indent == 0) {
                if (inExclude) flush()
                when {
                    trimmed == "exclude:" -> inExclude = true
                    trimmed.startsWith("exclude:") -> {
                        inExclude = false
                        problems += "$path: unsupported inline Qodana exclude: $trimmed"
                    }
                    else -> inExclude = false
                }
                entryIndent = -1
                inPaths = false
                pathsIndent = -1
                continue
            }
            if (!inExclude) continue
            if (trimmed.startsWith("- ")) {
                if (inPaths && pathsIndent >= 0 && indent > pathsIndent) {
                    val target = value(trimmed.removePrefix("- "))
                    if (target.isEmpty()) problems += "$path: Qodana exclude path is empty"
                    else paths += target
                    continue
                }
                flush()
                entrySeen = true
                if (entryIndent < 0) entryIndent = indent
                if (indent != entryIndent) {
                    problems += "$path: Qodana exclude entry has unexpected indentation"
                }
                val rest = trimmed.removePrefix("- ").trim()
                if (!rest.startsWith("name:")) {
                    problems += "$path: Qodana exclude entry must start with name: $rest"
                } else {
                    name = value(rest.substringAfter("name:"))
                }
                inPaths = false
                pathsIndent = -1
                continue
            }
            if (inPaths && pathsIndent >= 0 && indent <= pathsIndent) {
                inPaths = false
            }
            when {
                trimmed.startsWith("name:") -> {
                    if (name.isNotBlank()) problems += "$path: Qodana exclude name is duplicated"
                    else name = value(trimmed.substringAfter("name:"))
                }
                trimmed == "paths:" -> {
                    inPaths = true
                    pathsIndent = indent
                }
                trimmed.startsWith("paths:") -> {
                    problems += "$path: Qodana exclude uses unsupported inline paths: $trimmed"
                }
                else -> problems += "$path: unsupported Qodana exclude field: $trimmed"
            }
        }
        flush()
    }

    private fun scanCompilerConfig(
        path: String,
        file: File,
        found: MutableSet<ConfigSuppression>,
        problems: MutableList<String>,
    ) {
        for (raw in file.readLines()) {
            val line = raw.substringBefore('#').trim()
            if (line.isEmpty()) continue
            val match = COMPILER_SUPPRESSION.find(line)
            if (match != null) {
                found += ConfigSuppression(path, "ErrorProne.${match.groupValues[1]}:${match.groupValues[2]}")
            }
            val excluded = EXCLUDED_PATHS.find(line)
            if (excluded != null) {
                val value = excluded.groupValues[1].trim()
                if (value.isEmpty()) {
                    problems += "$path: -XepExcludedPaths needs a path pattern"
                } else {
                    found += ConfigSuppression(path, scopedRule("ErrorProne:-XepExcludedPaths", value))
                }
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
        var section: String? = null
        var entrySeen = false
        var entryIndent = -1
        var id: String? = null
        var expiry: String? = null
        var statementSeen = false
        var statementText = StringBuilder()
        var inStatementBlock = false
        var statementKeyIndent = -1
        var listKey: String? = null
        var listKeyIndent = -1
        val scope = mutableListOf<String>()

        fun flushEntry() {
            if (!entrySeen) return
            val entryId = id
            if (entryId.isNullOrBlank()) {
                problems += "$path: Trivy ignore entry needs an id"
            } else {
                val scopeKey = if (scope.isEmpty()) {
                    "global"
                } else {
                    "sha256-${sha256(scope.sorted().joinToString("\n"))}"
                }
                val base = if (section == null) "Trivy.$entryId" else "Trivy.$section.$entryId"
                found += ConfigSuppression(path, "$base:$scopeKey")
                val expiryValue = expiry
                if (expiryValue.isNullOrBlank()) {
                    problems += "$path: $base needs expired_at"
                } else {
                    try {
                        if (LocalDate.parse(expiryValue).isBefore(today)) {
                            problems += "$path: $base expired_at $expiryValue has expired"
                        }
                    } catch (_: DateTimeParseException) {
                        problems += "$path: $base expired_at '$expiryValue' is not an ISO-8601 date"
                    }
                }
                if (!statementSeen) {
                    problems += "$path: $base needs a statement"
                } else if (statementText.isBlank()) {
                    problems += "$path: $base needs a non-empty statement"
                }
            }
            entrySeen = false
            entryIndent = -1
            id = null
            expiry = null
            statementSeen = false
            statementText = StringBuilder()
            inStatementBlock = false
            statementKeyIndent = -1
            listKey = null
            listKeyIndent = -1
            scope.clear()
        }

        fun applyField(text: String, indent: Int) {
            val colon = text.indexOf(':')
            if (colon < 0) {
                problems += "$path: unsupported Trivy ignore field: $text"
                return
            }
            val key = text.substring(0, colon).trim()
            val rawValue = text.substring(colon + 1).trim()
            when (key) {
                "id" -> id = value(rawValue)
                "expired_at" -> expiry = value(rawValue)
                "statement" -> {
                    statementSeen = true
                    if (rawValue.startsWith("|") || rawValue.startsWith(">")) {
                        inStatementBlock = true
                        statementKeyIndent = indent
                    } else {
                        statementText = StringBuilder(value(rawValue))
                    }
                }
                "paths", "purls" -> {
                    if (rawValue.isNotEmpty()) {
                        problems += "$path: Trivy $key uses unsupported inline list: $rawValue"
                    } else {
                        listKey = key
                        listKeyIndent = indent
                    }
                }
                else -> problems += "$path: unsupported Trivy ignore field: $text"
            }
        }

        fun startEntry(rest: String, indent: Int) {
            entrySeen = true
            entryIndent = indent
            applyField(rest, indent)
        }

        for (raw in file.readLines()) {
            val line = raw.trimEnd()
            val trimmed = line.trim()
            if (trimmed.isEmpty() || trimmed.startsWith("#")) continue
            val indent = line.indexOfFirst { !it.isWhitespace() }
            if (inStatementBlock) {
                if (indent > statementKeyIndent) {
                    statementText.append(trimmed).append('\n')
                    continue
                }
                inStatementBlock = false
            }
            if (indent == 0) {
                when {
                    trimmed.startsWith("- ") -> {
                        flushEntry()
                        section = null
                        startEntry(trimmed.removePrefix("- ").trim(), 0)
                    }
                    trimmed.endsWith(":") -> {
                        flushEntry()
                        section = trimmed.removeSuffix(":").trim().ifEmpty { null }
                    }
                    else -> problems += "$path: unsupported Trivy ignore structure: $trimmed"
                }
                continue
            }
            if (trimmed.startsWith("- ")) {
                if (listKey != null && indent > listKeyIndent) {
                    val item = value(trimmed.removePrefix("- "))
                    if (item.isEmpty()) problems += "$path: Trivy $listKey item is empty"
                    else scope += "$listKey:$item"
                    continue
                }
                if (!entrySeen) {
                    startEntry(trimmed.removePrefix("- ").trim(), indent)
                    continue
                }
                if (indent == entryIndent) {
                    flushEntry()
                    startEntry(trimmed.removePrefix("- ").trim(), indent)
                    continue
                }
                problems += "$path: unsupported Trivy ignore list item: $trimmed"
                continue
            }
            if (listKey != null) {
                if (indent <= listKeyIndent) {
                    listKey = null
                    listKeyIndent = -1
                } else {
                    problems += "$path: unsupported Trivy ignore list continuation: $trimmed"
                    continue
                }
            }
            if (!entrySeen || indent <= entryIndent) {
                problems += "$path: unsupported Trivy ignore structure: $trimmed"
                continue
            }
            applyField(trimmed, indent)
        }
        flushEntry()
    }

    private fun scopedRule(base: String, value: String) = "$base:sha256-${sha256(value)}"

    private fun sha256(value: String): String =
        MessageDigest.getInstance("SHA-256")
            .digest(value.toByteArray(StandardCharsets.UTF_8))
            .joinToString("") { "%02x".format(it.toInt() and 0xff) }

    private fun value(raw: String) = raw.trim().trim('"', '\'')
}
