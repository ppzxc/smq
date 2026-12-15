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
            "-XepDisableAllChecks",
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
                if (!(inExclude && trimmed.startsWith("- "))) {
                    if (inExclude) flush()
                    val mapping = splitMapping(splitComment(trimmed))
                    val key = mapping?.let { scalar(it.first, path, problems) }
                    val remainder = mapping?.second?.trim().orEmpty()
                    entryIndent = -1
                    inPaths = false
                    pathsIndent = -1
                    if (key == "exclude") {
                        if (remainder.isEmpty()) {
                            inExclude = true
                        } else {
                            inExclude = false
                            problems += "$path: unsupported inline Qodana exclude: $trimmed"
                        }
                    } else {
                        inExclude = false
                    }
                    continue
                }
            }
            if (!inExclude) continue
            if (trimmed.startsWith("- ")) {
                if (inPaths && pathsIndent >= 0 && indent >= pathsIndent) {
                    val target = scalar(trimmed.removePrefix("- "), path, problems)
                    if (target == null) continue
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
                    name = scalar(rest.substringAfter("name:"), path, problems).orEmpty()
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
                    else name = scalar(trimmed.substringAfter("name:"), path, problems).orEmpty()
                }
                trimmed == "paths:" -> {
                    inPaths = true
                    pathsIndent = indent
                }
                trimmed.startsWith("paths:") -> {
                    val inline = inlineList(trimmed.substringAfter("paths:"), path, problems)
                    if (inline == null) {
                        problems += "$path: Qodana exclude uses unsupported inline paths: $trimmed"
                    } else {
                        paths += inline
                    }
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
            if (rawValue.startsWith("&") || rawValue.startsWith("*")) {
                problems += "$path: Trivy YAML anchors and aliases are unsupported: $rawValue"
                return
            }
            when (key) {
                "id" -> id = scalar(rawValue, path, problems)
                "expired_at" -> expiry = scalar(rawValue, path, problems)
                "statement" -> {
                    statementSeen = true
                    if (rawValue.startsWith("|") || rawValue.startsWith(">")) {
                        inStatementBlock = true
                        statementKeyIndent = indent
                    } else {
                        statementText = StringBuilder(scalar(rawValue, path, problems).orEmpty())
                    }
                }
                "paths", "purls" -> {
                    val cleaned = splitComment(rawValue).trim()
                    if (cleaned.isNotEmpty()) {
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
            applyField(rest, indent + 2)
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
                if (trimmed.startsWith("- ")) {
                    flushEntry()
                    startEntry(trimmed.removePrefix("- ").trim(), 0)
                } else {
                    val mapping = splitMapping(splitComment(trimmed))
                    val key = mapping?.let { scalar(it.first, path, problems) }
                    val remainder = mapping?.second?.let { splitComment(it).trim() }.orEmpty()
                    if (!key.isNullOrEmpty() && remainder.isEmpty()) {
                        flushEntry()
                        section = key
                    } else {
                        problems += "$path: unsupported Trivy ignore structure: $trimmed"
                    }
                }
                continue
            }
            if (trimmed.startsWith("- ")) {
                if (listKey != null && indent >= listKeyIndent) {
                    val rawItem = trimmed.removePrefix("- ").trim()
                    if (rawItem.startsWith("&") || rawItem.startsWith("*")) {
                        problems += "$path: Trivy YAML anchors and aliases are unsupported: $rawItem"
                        continue
                    }
                    val item = scalar(rawItem, path, problems)
                    if (item == null) continue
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

    private fun inlineList(raw: String, path: String, problems: MutableList<String>): List<String>? {
        val trimmed = splitComment(raw).trim()
        if (!trimmed.startsWith("[") || !trimmed.endsWith("]")) return null
        val body = trimmed.substring(1, trimmed.length - 1).trim()
        if (body.isEmpty()) return emptyList()
        val items = mutableListOf<String>()
        val current = StringBuilder()
        var quote: Char? = null
        var escaped = false
        var index = 0
        while (index < body.length) {
            val character = body[index]
            if (quote == '\'') {
                if (character == '\'') {
                    if (index + 1 < body.length && body[index + 1] == '\'') {
                        current.append("''")
                        index += 2
                        continue
                    }
                    quote = null
                }
                current.append(character)
                index++
                continue
            }
            if (quote == '"') {
                if (escaped) {
                    escaped = false
                    current.append(character)
                } else if (character == '\\') {
                    escaped = true
                    current.append(character)
                } else if (character == '"') {
                    quote = null
                    current.append(character)
                } else {
                    current.append(character)
                }
                index++
                continue
            }
            when (character) {
                '\'', '"' -> {
                    quote = character
                    current.append(character)
                }
                ',' -> {
                    val item = scalar(current.toString(), path, problems)
                    if (item.isNullOrEmpty()) return null
                    items += item
                    current.setLength(0)
                }
                else -> current.append(character)
            }
            index++
        }
        if (quote != null) return null
        val last = scalar(current.toString(), path, problems)
        if (last.isNullOrEmpty()) return null
        items += last
        return items
    }

    private val SIMPLE_ESCAPES = mapOf(
        '0' to '\u0000',
        'a' to '\u0007',
        'b' to '\b',
        't' to '\t',
        'n' to '\n',
        'v' to '\u000B',
        'f' to '\u000C',
        'r' to '\r',
        'e' to '\u001B',
        ' ' to ' ',
        '"' to '"',
        '/' to '/',
        '\\' to '\\',
        'N' to '\u0085',
        '_' to '\u00A0',
        'L' to '\u2028',
        'P' to '\u2029',
    )

    private fun scalar(raw: String, path: String, problems: MutableList<String>): String? {
        val text = splitComment(raw).trim()
        if (text.isEmpty()) return ""
        if (text.startsWith("&") || text.startsWith("*")) {
            problems += "$path: YAML anchors and aliases are unsupported: $text"
            return null
        }
        if (text.startsWith("'")) return singleQuoted(text, path, problems)
        if (text.startsWith("\"")) return doubleQuoted(text, path, problems)
        return text
    }

    private fun singleQuoted(text: String, path: String, problems: MutableList<String>): String? {
        val result = StringBuilder()
        var index = 1
        while (index < text.length) {
            val character = text[index]
            if (character == '\'') {
                if (index + 1 < text.length && text[index + 1] == '\'') {
                    result.append('\'')
                    index += 2
                    continue
                }
                if (index != text.length - 1) {
                    problems += "$path: unsupported text after single-quoted YAML scalar: $text"
                    return null
                }
                return result.toString()
            }
            result.append(character)
            index++
        }
        problems += "$path: unterminated single-quoted YAML scalar: $text"
        return null
    }

    private fun doubleQuoted(text: String, path: String, problems: MutableList<String>): String? {
        val result = StringBuilder()
        var index = 1
        while (index < text.length) {
            val character = text[index]
            if (character == '"') {
                if (index != text.length - 1) {
                    problems += "$path: unsupported text after double-quoted YAML scalar: $text"
                    return null
                }
                return result.toString()
            }
            if (character != '\\') {
                result.append(character)
                index++
                continue
            }
            if (index + 1 >= text.length) {
                problems += "$path: unterminated escape in double-quoted YAML scalar: $text"
                return null
            }
            val escape = text[index + 1]
            val simple = SIMPLE_ESCAPES[escape]
            if (simple != null) {
                result.append(simple)
                index += 2
                continue
            }
            val digits = when (escape) {
                'x' -> 2
                'u' -> 4
                'U' -> 8
                else -> 0
            }
            if (digits == 0) {
                problems += "$path: unsupported YAML escape \\$escape in scalar: $text"
                return null
            }
            if (index + 2 + digits > text.length) {
                problems += "$path: incomplete YAML escape \\$escape in scalar: $text"
                return null
            }
            val hex = text.substring(index + 2, index + 2 + digits)
            val codePoint = hex.toIntOrNull(16)
            if (codePoint == null || !Character.isValidCodePoint(codePoint) || codePoint in 0xD800..0xDFFF) {
                problems += "$path: invalid YAML escape \\$escape$hex in scalar: $text"
                return null
            }
            result.appendCodePoint(codePoint)
            index += 2 + digits
        }
        problems += "$path: unterminated double-quoted YAML scalar: $text"
        return null
    }

    private fun splitComment(raw: String): String {
        var quote: Char? = null
        var escaped = false
        var index = 0
        while (index < raw.length) {
            val character = raw[index]
            if (quote == '\'') {
                if (character == '\'') {
                    if (index + 1 < raw.length && raw[index + 1] == '\'') {
                        index += 2
                        continue
                    }
                    quote = null
                }
                index++
                continue
            }
            if (quote == '"') {
                if (escaped) {
                    escaped = false
                } else if (character == '\\') {
                    escaped = true
                } else if (character == '"') {
                    quote = null
                }
                index++
                continue
            }
            when {
                character == '\'' || character == '"' -> quote = character
                character == '#' && (index == 0 || raw[index - 1].isWhitespace()) ->
                    return raw.substring(0, index).trimEnd()
            }
            index++
        }
        return raw
    }

    private fun splitMapping(text: String): Pair<String, String>? {
        var quote: Char? = null
        var escaped = false
        var index = 0
        while (index < text.length) {
            val character = text[index]
            if (quote == '\'') {
                if (character == '\'') {
                    if (index + 1 < text.length && text[index + 1] == '\'') {
                        index += 2
                        continue
                    }
                    quote = null
                }
                index++
                continue
            }
            if (quote == '"') {
                if (escaped) {
                    escaped = false
                } else if (character == '\\') {
                    escaped = true
                } else if (character == '"') {
                    quote = null
                }
                index++
                continue
            }
            when (character) {
                '\'', '"' -> quote = character
                ':' -> return text.substring(0, index).trim() to text.substring(index + 1).trim()
            }
            index++
        }
        return null
    }

    private fun scopedRule(base: String, value: String) = "$base:sha256-${sha256(value)}"

    private fun sha256(value: String): String =
        MessageDigest.getInstance("SHA-256")
            .digest(value.toByteArray(StandardCharsets.UTF_8))
            .joinToString("") { "%02x".format(it.toInt() and 0xff) }
}
