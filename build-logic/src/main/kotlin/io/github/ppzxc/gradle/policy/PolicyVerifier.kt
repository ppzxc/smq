package io.github.ppzxc.gradle.policy

import java.time.LocalDate
import java.time.format.DateTimeParseException

object PolicyVerifier {
    private const val MAX_REVIEW_YEARS = 1L
    private val PMD_RULE = Regex("PMD\\.[A-Za-z][A-Za-z0-9]*")
    private val ALLOWED_POLICY_KEYS = buildSet {
        listOf(
            "AtLeastOneConstructor",
            "AvoidFieldNameMatchingMethodName",
            "AvoidInstantiatingObjectsInLoops",
            "AvoidLiteralsInIfCondition",
            "AvoidSynchronizedStatement",
            "AvoidUsingVolatile",
            "CommentDefaultAccessModifier",
            "CommentRequired",
            "ControlFlowInTest",
            "CouplingBetweenObjects",
            "DataClass",
            "DoNotUseThreads",
            "ExcessiveImports",
            "GodClass",
            "LawOfDemeter",
            "LongVariable",
            "LoosePackageCoupling",
            "NullAssignment",
            "OnlyOneReturn",
            "PrematureDeclaration",
            "ShortClassName",
            "ShortMethodName",
            "ShortVariable",
            "TooManyMethods",
            "UncommentedEmptyConstructor",
            "UncommentedEmptyMethodBody",
            "UseConcurrentHashMap",
            "UseProperClassLoader",
            "VariableDeclarationUsageDistance",
        ).forEach { add("config/pmd/all.xml" to "PMD.$it:exclude") }
        listOf(
            "AvoidDuplicateLiterals",
            "TooManyStaticImports",
            "UseExplicitTypes",
        ).forEach { add("config/pmd/test.xml" to "PMD.$it:exclude") }
        listOf(
            "AddNullMarkedToClass",
            "BooleanParameter",
            "CanIgnoreReturnValueSuggester",
            "ImmutableMemberCollection",
            "InitializeInline",
            "Java8ApiChecker",
            "MissingJavadoc",
            "UnnecessaryFinal",
            "Var",
            "VarWithPrimitive",
            "YodaCondition",
        ).forEach { add("config/errorprone/checks.cfg" to "ErrorProne.$it:OFF") }
        add("config/errorprone/test.cfg" to "ErrorProne.SystemExitOutsideMain:OFF")
        add("config/errorprone/test.cfg" to "ErrorProne.SystemOut:OFF")
        add("config/qodana/qodana.yaml" to "Qodana.All:build-logic/build/generated-sources")
    }

    fun verify(
        registry: Registry,
        found: Set<Found>,
        today: LocalDate,
        sourceSets: Set<String>,
        spotbugsMatches: Set<SpotBugsMatch> = emptySet(),
        configFound: Set<ConfigSuppression> = emptySet(),
    ): List<String> {
        val problems = registry.problems.toMutableList()
        registry.entries.forEach { problems += checkApproval("entry ${it.path} ${it.member}", it.approval, today) }
        registry.scoped.forEach {
            val label = "scoped ${it.sourceSet} ${it.approval.rule}"
            problems += checkApproval(label, it.approval, today)
            if (it.sourceSet !in sourceSets) problems += "$label: unknown sourceSet, expected one of $sourceSets"
            if (!PMD_RULE.matches(it.approval.rule)) problems += "$label: scoped exceptions support PMD rules only (PMD.<RuleName>)"
        }
        registry.spotbugs.forEach {
            val label = "spotbugs ${it.clazz} ${it.member}"
            problems += checkApproval(label, it.approval, today)
            if (it.sourceSet !in sourceSets) problems += "$label: unknown sourceSet '${it.sourceSet}', expected one of $sourceSets"
        }
        registry.config.forEach {
            val label = "config ${it.path} ${it.rule}"
            problems += checkApproval(label, it.approval, today)
            if (it.path.isBlank()) problems += "$label: path is required"
        }
        registry.policy.forEach {
            val label = "policy entry ${it.path} ${it.rule}".replace(Regex("\\s+"), " ")
            if (it.path.isBlank()) problems += "$label: path is required"
            if (it.rule.isBlank()) problems += "$label: rule is required"
            if (it.reason.isBlank()) problems += "$label: reason is required"
            if (it.path.isNotBlank() && it.rule.isNotBlank() && (it.path to it.rule) !in ALLOWED_POLICY_KEYS) {
                problems += "$label: rule policy is not allowed; register a config exception with approval instead"
            }
        }
        problems += verifySpotBugs(registry.spotbugs, spotbugsMatches)
        registry.entries.groupBy { Triple(it.path, it.member, it.approval.rule) }
            .filterValues { it.size > 1 }
            .keys.forEach { problems += "duplicate entry ${it.first} ${it.second} ${it.third}" }
        registry.scoped.groupBy { it.sourceSet to it.approval.rule }
            .filterValues { it.size > 1 }
            .keys.forEach { problems += "duplicate scoped ${it.first} ${it.second}" }
        registry.config.groupBy { it.path to it.rule }
            .filterValues { it.size > 1 }
            .keys.forEach { problems += "duplicate config ${it.first} ${it.second}" }
        registry.policy.groupBy { it.path to it.rule }
            .filterValues { it.size > 1 }
            .keys.forEach { problems += "duplicate policy entry ${it.first} ${it.second}" }

        val configKeys = registry.config.map { it.path to it.rule }.toSet()
        val policyKeys = registry.policy.map { it.path to it.rule }.toSet()
        (configKeys intersect policyKeys).forEach {
            problems += "duplicate config and policy ${it.first} ${it.second}"
        }
        val registeredConfigKeys = configKeys + policyKeys
        for ((path, rule) in configFound) {
            val label = "config $path $rule"
            if (path to rule !in registeredConfigKeys) {
                problems += "$label: suppression has no entry in the policy exception registry"
            }
        }
        val foundConfigKeys = configFound.map { it.path to it.rule }.toSet()
        configKeys.filter { it !in foundConfigKeys }
            .forEach { problems += "orphan config entry ${it.first} ${it.second}: no matching suppression" }
        policyKeys.filter { it !in foundConfigKeys }
            .forEach { problems += "orphan policy entry ${it.first} ${it.second}: no matching suppression" }

        val scopedKeys = registry.scoped.map { it.sourceSet to it.approval.rule }.toSet()
        val entryKeys = registry.entries.map { Triple(it.path, it.member, it.approval.rule) }.toSet()
        for ((path, sourceSet, member, rule) in found) {
            val label = "$path $member $rule"
            when {
                rule == "PMD" -> problems += "$label: blanket PMD suppression is forbidden"
                sourceSet to rule in scopedKeys ->
                    problems += "$label: already covered by a scoped exception, remove the annotation"
                Triple(path, member, rule) !in entryKeys ->
                    problems += "$label: suppression has no entry in the policy exception registry"
            }
        }
        val foundKeys = found.map { Triple(it.path, it.member, it.rule) }.toSet()
        entryKeys.filter { it !in foundKeys }
            .forEach { problems += "orphan entry ${it.first} ${it.second} ${it.third}: no matching suppression" }
        return problems
    }

    private fun verifySpotBugs(entries: List<SpotBugsEntry>, matches: Set<SpotBugsMatch>): List<String> {
        val problems = mutableListOf<String>()
        val keys = entries.map { SpotBugsMatch(it.clazz, it.member, it.approval.rule, it.sourceSet) }
        fun SpotBugsMatch.label() = "${if (sourceSet == MAIN_SOURCE_SET) "" else "[$sourceSet] "}$clazz $member $pattern"
        keys.groupBy { it }.filterValues { it.size > 1 }.keys
            .forEach { problems += "duplicate spotbugs entry ${it.label()}" }
        matches.filter { it !in keys }.forEach {
            problems += "spotbugs filter ${it.label()}: no entry in the policy exception registry"
        }
        keys.filter { it !in matches }.toSet().forEach {
            problems += "orphan spotbugs entry ${it.label()}: no matching <Match> in the filter"
        }
        (keys + matches).filter { it.clazz.startsWith("~") && it.sourceSet == MAIN_SOURCE_SET }.toSet().forEach {
            problems += "spotbugs ${it.label()}: wildcard class patterns are allowed only in a test source set"
        }
        return problems
    }

    private fun checkApproval(label: String, approval: Approval, today: LocalDate): List<String> {
        val problems = mutableListOf<String>()
        if (approval.rule.isBlank()) problems += "$label: rule is required"
        if (approval.reason.isBlank()) problems += "$label: reason is required"
        if (approval.approvedBy.isBlank()) problems += "$label: approvedBy is required"
        try {
            val review = LocalDate.parse(approval.reviewBy)
            if (review.isBefore(today)) problems += "$label: reviewBy ${approval.reviewBy} has expired"
            if (review.isAfter(today.plusYears(MAX_REVIEW_YEARS))) {
                problems += "$label: reviewBy ${approval.reviewBy} is more than $MAX_REVIEW_YEARS year away"
            }
        } catch (_: DateTimeParseException) {
            problems += "$label: reviewBy '${approval.reviewBy}' is not an ISO-8601 date"
        }
        return problems
    }
}
