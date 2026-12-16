package io.github.ppzxc.gradle.policy

import java.io.File
import javax.xml.XMLConstants
import javax.xml.parsers.DocumentBuilderFactory
import org.w3c.dom.Element

const val MAIN_SOURCE_SET = "main"
const val TEST_SOURCE_SET = "test"
const val SPOTBUGS_FILTER = "config/spotbugs/exclude.xml"
const val SPOTBUGS_TEST_FILTER = "config/spotbugs/exclude-test.xml"

data class Approval(
    val rule: String,
    val reason: String,
    val approvedBy: String,
    val reviewBy: String,
)

data class Entry(val path: String, val member: String, val approval: Approval)

data class SpotBugsEntry(val clazz: String, val member: String, val approval: Approval, val sourceSet: String)

data class Scoped(val sourceSet: String, val approval: Approval)

data class ConfigEntry(val path: String, val rule: String, val approval: Approval)

data class PolicyEntry(val path: String, val rule: String, val reason: String)

data class Registry(
    val entries: List<Entry>,
    val scoped: List<Scoped>,
    val spotbugs: List<SpotBugsEntry>,
    val problems: List<String>,
    val config: List<ConfigEntry> = emptyList(),
    val policy: List<PolicyEntry> = emptyList(),
)

object PolicyRegistryParser {
    private val ENTRY_ATTRIBUTES = setOf("path", "member", "rule", "approvedBy", "reviewBy")
    private val SPOTBUGS_ATTRIBUTES = setOf("class", "member", "rule", "sourceSet", "approvedBy", "reviewBy")
    private val SCOPED_ATTRIBUTES = setOf("sourceSet", "rule", "approvedBy", "reviewBy")
    private val CONFIG_ATTRIBUTES = setOf("path", "rule", "approvedBy", "reviewBy")
    private val POLICY_ATTRIBUTES = setOf("path", "rule")

    fun parse(file: File): Registry {
        val factory = DocumentBuilderFactory.newInstance().apply {
            setFeature(XMLConstants.FEATURE_SECURE_PROCESSING, true)
            setFeature("http://apache.org/xml/features/disallow-doctype-decl", true)
        }
        val root = factory.newDocumentBuilder().parse(file).documentElement
        val problems = mutableListOf<String>()
        if (root.tagName != "policyExceptions") {
            problems += "root element must be <policyExceptions>, was <${root.tagName}>"
        }
        val entries = mutableListOf<Entry>()
        val scoped = mutableListOf<Scoped>()
        val spotbugs = mutableListOf<SpotBugsEntry>()
        val config = mutableListOf<ConfigEntry>()
        val policy = mutableListOf<PolicyEntry>()
        val children = root.childNodes
        for (index in 0 until children.length) {
            val element = children.item(index) as? Element ?: continue
            when (element.tagName) {
                "entry" -> {
                    unknownAttributes(element, ENTRY_ATTRIBUTES, problems)
                    entries += Entry(element.getAttribute("path"), element.getAttribute("member"), approval(element))
                }
                "scoped" -> {
                    unknownAttributes(element, SCOPED_ATTRIBUTES, problems)
                    scoped += Scoped(element.getAttribute("sourceSet"), approval(element))
                }
                "spotbugs" -> {
                    unknownAttributes(element, SPOTBUGS_ATTRIBUTES, problems)
                    spotbugs += SpotBugsEntry(
                        element.getAttribute("class"),
                        element.getAttribute("member"),
                        approval(element),
                        element.getAttribute("sourceSet").ifEmpty { MAIN_SOURCE_SET },
                    )
                }
                "config" -> {
                    unknownAttributes(element, CONFIG_ATTRIBUTES, problems)
                    config += ConfigEntry(
                        element.getAttribute("path"),
                        element.getAttribute("rule"),
                        approval(element),
                    )
                }
                "policy" -> {
                    unknownAttributes(element, POLICY_ATTRIBUTES, problems)
                    policy += PolicyEntry(
                        element.getAttribute("path"),
                        element.getAttribute("rule"),
                        element.textContent.trim(),
                    )
                }
                else -> problems += "unknown element <${element.tagName}>"
            }
        }
        return Registry(entries, scoped, spotbugs, problems, config, policy)
    }

    private fun approval(element: Element) = Approval(
        rule = element.getAttribute("rule"),
        reason = element.textContent.trim(),
        approvedBy = element.getAttribute("approvedBy"),
        reviewBy = element.getAttribute("reviewBy"),
    )

    private fun unknownAttributes(element: Element, allowed: Set<String>, problems: MutableList<String>) {
        val attributes = element.attributes
        for (index in 0 until attributes.length) {
            val name = attributes.item(index).nodeName
            if (name !in allowed) problems += "<${element.tagName}> has unknown attribute '$name'"
        }
    }
}

data class SpotBugsMatch(val clazz: String, val member: String, val pattern: String, val sourceSet: String)

object SpotBugsFilterParser {
    fun parse(file: File, problems: MutableList<String>, sourceSet: String): Set<SpotBugsMatch> {
        val factory = DocumentBuilderFactory.newInstance().apply {
            setFeature(XMLConstants.FEATURE_SECURE_PROCESSING, true)
            setFeature("http://apache.org/xml/features/disallow-doctype-decl", true)
        }
        val matches = factory.newDocumentBuilder().parse(file).documentElement.getElementsByTagName("Match")
        val result = linkedSetOf<SpotBugsMatch>()
        for (index in 0 until matches.length) {
            val match = matches.item(index) as Element
            fun attribute(tag: String, name: String) =
                (match.getElementsByTagName(tag).item(0) as? Element)?.getAttribute(name).orEmpty()
            val clazz = attribute("Class", "name")
            val pattern = attribute("Bug", "pattern")
            if (clazz.isBlank() || pattern.isBlank()) {
                problems += "${file.name}: <Match> #${index + 1} needs a <Class name> and a <Bug pattern>"
                continue
            }
            val member = attribute("Method", "name").ifEmpty { attribute("Field", "name") }
            val params = attribute("Method", "params")
            result += SpotBugsMatch(clazz, if (params.isEmpty()) member else "$member($params)", pattern, sourceSet)
        }
        return result
    }
}
