package io.github.ppzxc.gradle

internal enum class PmdTier(private val taskSuffix: String, private val ruleSetName: String) {
    MUST("", "must"),
    SHOULD("Should", "should"),
    ALL("All", "all"),
    ;

    val baseRuleSetPath: String
        get() = "config/pmd/$ruleSetName.xml"

    fun taskName(sourceSet: String): String =
        "pmd${sourceSet.replaceFirstChar(Char::uppercase)}$taskSuffix"

    fun generatedRuleSetFileName(sourceSet: String): String =
        "$sourceSet-$ruleSetName.xml"
}
