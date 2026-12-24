package io.github.ppzxc.gradle.policy

import java.io.File
import java.nio.file.Files
import java.time.LocalDate
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue
import net.sourceforge.pmd.PMDConfiguration
import net.sourceforge.pmd.PmdAnalysis
import net.sourceforge.pmd.lang.rule.RuleSetLoader
import org.gradle.testfixtures.ProjectBuilder
import org.junit.jupiter.api.io.TempDir

class PolicyExceptionsTest {
    private val today = LocalDate.of(2026, 12, 1)
    private val sources = setOf("main", "test")

    private fun scan(source: String, path: String = "src/main/java/p/A.java"): ScanResult {
        val dir = Files.createTempDirectory("policy").toFile()
        val file = File(dir, "A.java").apply { writeText(source) }
        return SuppressionScanner.scan(mapOf(path to file)) { "main" }
    }

    private fun approval(rule: String, review: String = "2027-06-01", by: String = "owner", reason: String = "why") =
        Approval(rule, reason, by, review)

    @Test
    fun generatedRulesetExcludesScopedRuleOfItsSourceSet(@TempDir dir: File) =
        assertScopedExclusion(dir, "category/java/errorprone.xml", true)

    @Test
    fun generatedRulesetSkipsScopedRuleMissingFromTheBase(@TempDir dir: File) =
        assertScopedExclusion(dir, "category/java/errorprone.xml/AvoidDecimalLiteralsInBigDecimalConstructor", false)

    private fun assertScopedExclusion(dir: File, ref: String, contained: Boolean) {
        val project = ProjectBuilder.builder().withProjectDir(dir).build()
        val task = project.tasks.register("generateRules", GeneratePolicyRuleSets::class.java).get()
        val rule = "CloseResource"
        fun base(name: String, ref: String) = File(dir, "$name.xml").apply {
            writeText("""
                <ruleset name="$name" xmlns="http://pmd.sourceforge.net/ruleset/2.0.0">
                    <description>$name</description>
                    <rule ref="$ref" />
                </ruleset>
            """.trimIndent())
        }
        task.registry.set(File(dir, "policy.xml").apply {
            writeText("""
                <policyExceptions>
                    <scoped sourceSet="test" rule="PMD.$rule" approvedBy="owner" reviewBy="2027-06-01">fixture</scoped>
                </policyExceptions>
            """.trimIndent())
        })
        task.ruleSet.set(base("rules", ref))
        task.testRuleSet.set(File(dir, "test-rules.xml").apply {
            writeText("""<ruleset name="t"><rule ref="rules.xml"><exclude name="EmptyCatchBlock" /></rule></ruleset>""")
        })
        task.sourceSets.set(listOf("main", "test"))
        val generated = File(dir, "generated")
        task.outputDir.set(generated)

        task.generate()

        for (excluded in listOf(rule, "EmptyCatchBlock")) {
            val exclusion = "<exclude name=\"$excluded\""
            val excluding = generated.listFiles().orEmpty().filter { exclusion in it.readText() }.map { it.name }.toSet()
            assertEquals(if (contained) setOf("test.xml") else emptySet(), excluding)
        }
    }

    @Test
    fun scannerKeysMembersByEnclosingDeclaration() {
        val result = scan(
            """
            package p;
            @SuppressWarnings("ArrayRecordComponent")
            class A {
                @SuppressWarnings({"PMD.CloseResource", "unchecked"}) void m() {}
                @SuppressWarnings("PMD.CloseResource") void m(int x) {}
                @SuppressWarnings("PMD.UnusedAssignment") A() {}
                @SuppressWarnings("PMD.SystemPrintln") static final int F = 1;
                void local() { @SuppressWarnings("PMD.CloseResource") var v = 1; }
                void anon() { new Object() { @SuppressWarnings("PMD.X") void inner() {} }; }
                static class B { @SuppressWarnings("PMD.Y") void n() {} }
                record R(@SuppressWarnings("PMD.Z") int a) {}
            }
            """.trimIndent(),
        )
        val keys = result.found.map { it.member to it.rule }.toSet()
        assertEquals(
            setOf(
                "A" to "ArrayRecordComponent",
                "A#m()" to "PMD.CloseResource",
                "A#m()" to "unchecked",
                "A#m(int)" to "PMD.CloseResource",
                "A#<init>()" to "PMD.UnusedAssignment",
                "A#F" to "PMD.SystemPrintln",
                "A#local()" to "PMD.CloseResource",
                "A#anon()" to "PMD.X",
                "A.B#n()" to "PMD.Y",
                "A.R#a" to "PMD.Z",
            ),
            keys,
        )
        assertEquals(emptyList(), result.problems)
        assertTrue(result.found.all { it.sourceSet == "main" })
    }

    @Test
    fun scannerKeysOverloadsBySimpleParameterTypes() {
        val result = scan(
            """
            class A {
                @SuppressWarnings("PMD.X") void g(@Deprecated java.util.List<String> a, int... b) {}
            }
            """.trimIndent(),
        )
        assertEquals(setOf("A#g(java.util.List<String>,int[])"), result.found.map { it.member }.toSet())
    }

    @Test
    fun scannerSeesModuleAnnotations() {
        val result = scan("@SuppressWarnings(\"PMD.CloseResource\") module m {}", "src/main/java/module-info.java")
        assertEquals(setOf("PMD.CloseResource"), result.found.map { it.rule }.toSet())
    }

    @Test
    fun scannerRejectsNonLiteralValuesAndSyntaxErrors() {
        assertEquals(1, scan("class A { static final String K = \"x\"; @SuppressWarnings(K) void m() {} }").problems.size)
        assertTrue(scan("class A {").problems.isNotEmpty())
    }

    @Test
    fun kotlinScannerDistinguishesExpressionAndDeclarationSuppressions() {
        val path = "build-logic/src/main/kotlin/A.kt"
        val file = File.createTempFile("policy", ".kt").apply {
            writeText(
                """
                import kotlin.Suppress as Ignore

                @Suppress("unused")
                class A {
                    @Ignore("unused")
                    fun f(value: Boolean) {
                        val result = run {
                            @kotlin.Suppress("UsePropertyAccessSyntax")
                            setEnabled(value)
                        }
                    }
                }
                """.trimIndent(),
            )
        }
        val scan = KotlinSuppressionScanner.scan(mapOf(path to file))
        assertEquals(emptyList(), scan.problems)
        assertEquals(
            setOf("A" to "unused", "A#f(Boolean)" to "unused", "A#f(Boolean)@setEnabled(value)" to "UsePropertyAccessSyntax"),
            scan.found.map { it.member to it.rule }.toSet(),
        )
    }

    @Test
    fun kotlinScannerScansGradleKtsScripts(@TempDir dir: File) {
        val path = "build-logic/src/main/kotlin/smq.sample.gradle.kts"
        val file = File(dir, "smq.sample.gradle.kts").apply {
            writeText(
                """
                @Suppress("unused")
                fun helper(value: Boolean) {
                    run {
                        @Suppress("UsePropertyAccessSyntax")
                        setEnabled(value)
                    }
                }
                """.trimIndent(),
            )
        }
        val scan = KotlinSuppressionScanner.scan(mapOf(path to file))
        assertEquals(emptyList(), scan.problems)
        assertEquals(
            setOf("helper(Boolean)" to "unused", "helper(Boolean)@setEnabled(value)" to "UsePropertyAccessSyntax"),
            scan.found.map { it.member to it.rule }.toSet(),
        )
    }

    @Test
    fun verifierAcceptsMatchingRegistry() {
        val registry = Registry(
            listOf(Entry("src/main/java/A.java", "A#m", approval("PMD.X"))),
            listOf(Scoped("test", approval("PMD.CloseResource"))),
            emptyList(),
            emptyList(),
        )
        val found = setOf(Found("src/main/java/A.java", "main", "A#m", "PMD.X"))
        assertEquals(emptyList(), PolicyVerifier.verify(registry, found, today, sources))
    }

    @Test
    fun verifierReportsMissingOrphanRedundantAndBlanket() {
        val registry = Registry(
            listOf(Entry("src/main/java/A.java", "A#gone", approval("PMD.X"))),
            listOf(Scoped("test", approval("PMD.CloseResource"))),
            emptyList(),
            emptyList(),
        )
        val found = setOf(
            Found("src/main/java/A.java", "main", "A#m", "PMD.Y"),
            Found("src/test/java/T.java", "test", "T#t", "PMD.CloseResource"),
            Found("src/main/java/A.java", "main", "A#b", "PMD"),
        )
        val text = PolicyVerifier.verify(registry, found, today, sources).joinToString("\n")
        assertTrue("A#m PMD.Y: suppression has no entry" in text, text)
        assertTrue("orphan entry src/main/java/A.java A#gone PMD.X" in text, text)
        assertTrue("T#t PMD.CloseResource: already covered by a scoped exception" in text, text)
        assertTrue("blanket PMD suppression" in text, text)
    }

    @Test
    fun verifierScopesDoNotCoverOtherSourceSetsOrRules() {
        val registry = Registry(
            emptyList(),
            listOf(Scoped("test", approval("PMD.CloseResource"))),
            emptyList(),
            emptyList(),
        )
        val found = setOf(
            Found("src/main/java/A.java", "main", "A#a", "PMD.CloseResource"),
            Found("src/test/java/T.java", "test", "T#t", "PMD.UnusedAssignment"),
        )
        val text = PolicyVerifier.verify(registry, found, today, sources).joinToString("\n")
        assertTrue("src/main/java/A.java A#a PMD.CloseResource: suppression has no entry" in text, text)
        assertTrue("src/test/java/T.java T#t PMD.UnusedAssignment: suppression has no entry" in text, text)
        assertTrue("already covered by a scoped exception" !in text, text)
    }

    @Test
    fun verifierRejectsExpiredFarAndMalformedApprovals() {
        fun problems(review: String, by: String = "owner", reason: String = "why") = PolicyVerifier.verify(
            Registry(listOf(Entry("a", "A", approval("PMD.X", review, by, reason))), emptyList(), emptyList(), emptyList()),
            setOf(Found("a", "main", "A", "PMD.X")),
            today,
            sources,
        ).joinToString("\n")
        assertTrue("expired" in problems("2026-11-30"))
        assertTrue("more than 1 year" in problems("2027-12-02"))
        assertTrue("not an ISO-8601 date" in problems("soon"))
        assertTrue("approvedBy is required" in problems("2027-06-01", by = ""))
        assertTrue("reason is required" in problems("2027-06-01", reason = ""))
        assertEquals("", problems("2027-12-01"))
    }

    @Test
    fun verifierRejectsDuplicatesAndNonPmdScopes() {
        val entry = Entry("a", "A", approval("PMD.X"))
        val registry = Registry(
            listOf(entry, entry),
            listOf(Scoped("test", approval("Foo")), Scoped("tset", approval("PMD.Y")), Scoped("test", approval("PMD.a\"b"))),
            emptyList(),
            emptyList(),
        )
        val text = PolicyVerifier.verify(registry, setOf(Found("a", "main", "A", "PMD.X")), today, sources).joinToString("\n")
        assertTrue("duplicate entry a A PMD.X" in text, text)
        assertTrue("PMD rules only" in text, text)
        assertTrue("unknown sourceSet" in text, text)
    }

    @Test
    fun verifierMatchesSpotBugsFilterAgainstRegistry() {
        val kept = SpotBugsMatch("p.C", "m", "EI", "main")
        val registry = Registry(
            emptyList(),
            emptyList(),
            listOf(
                SpotBugsEntry("p.C", "m", approval("EI"), "main"),
                SpotBugsEntry("p.Gone", "", approval("SE", review = "2020-01-01"), "main"),
            ),
            emptyList(),
        )
        val text = PolicyVerifier.verify(registry, emptySet(), today, sources, setOf(kept, SpotBugsMatch("p.New", "", "XX", "main")))
            .joinToString("\n")
        assertTrue("spotbugs filter p.New  XX: no entry" in text, text)
        assertTrue("orphan spotbugs entry p.Gone  SE" in text, text)
        assertTrue("spotbugs p.Gone : reviewBy 2020-01-01 has expired" in text, text)
        assertTrue("p.C m" !in text.replace("spotbugs p.C m", ""), text)
    }

    @Test
    fun verifierAllowsSpotBugsWildcardsOnlyInTestSourceSet() {
        val wildcardTest = SpotBugsMatch("~.*", "", "XX", "test")
        val wildcardMain = SpotBugsMatch("~.*", "", "YY", "main")
        val registry = Registry(
            emptyList(),
            emptyList(),
            listOf(
                SpotBugsEntry("~.*", "", approval("XX"), "test"),
                SpotBugsEntry("~.*", "", approval("YY"), "main"),
                SpotBugsEntry("p.C", "", approval("ZZ"), "bench"),
            ),
            emptyList(),
        )
        val text = PolicyVerifier.verify(registry, emptySet(), today, sources, setOf(wildcardTest, wildcardMain)).joinToString("\n")
        assertTrue("spotbugs ~.*  YY: wildcard class patterns are allowed only in a test source set" in text, text)
        assertTrue("[test] ~.*  XX" !in text, text)
        assertTrue("unknown sourceSet 'bench'" in text, text)
    }

    @Test
    fun parserReadsEntriesAndFlagsUnknownContent() {
        val file = File.createTempFile("policy", ".xml").apply {
            writeText(
                """
                <policyExceptions>
                  <scoped sourceSet="test" rule="PMD.CloseResource" approvedBy="o" reviewBy="2027-01-01"> reason </scoped>
                  <entry path="p" member="M" rule="PMD.X" approvedBy="o" reviewBy="2027-01-01" extra="1">r</entry>
                  <bogus/>
                </policyExceptions>
                """.trimIndent(),
            )
        }
        val registry = PolicyRegistryParser.parse(file)
        assertEquals("reason", registry.scoped.single().approval.reason)
        assertEquals("M", registry.entries.single().member)
        assertEquals(2, registry.problems.size)
    }

    @Test
    fun parsersReadSpotBugsSourceSetAndTagFilterMatches() {
        val registryFile = File.createTempFile("policy", ".xml").apply {
            writeText(
                """
                <policyExceptions>
                  <spotbugs class="~.*" member="" sourceSet="test" rule="A" approvedBy="o" reviewBy="2027-01-01">r</spotbugs>
                  <spotbugs class="p.C" member="m" rule="B" approvedBy="o" reviewBy="2027-01-01">r</spotbugs>
                </policyExceptions>
                """.trimIndent(),
            )
        }
        val spotbugs = PolicyRegistryParser.parse(registryFile).spotbugs
        assertEquals(listOf("test", "main"), spotbugs.map { it.sourceSet })

        val filterFile = File.createTempFile("filter", ".xml").apply {
            writeText("<FindBugsFilter><Match><Class name=\"p.C\"/><Bug pattern=\"B\"/></Match></FindBugsFilter>")
        }
        val problems = mutableListOf<String>()
        val matches = SpotBugsFilterParser.parse(filterFile, problems, TEST_SOURCE_SET)
        assertEquals(setOf(SpotBugsMatch("p.C", "", "B", TEST_SOURCE_SET)), matches)
        assertTrue(problems.isEmpty(), problems.toString())
    }

    @Test
    fun configScannerFindsPmdQodanaCompilerAndTrivySuppressions(@TempDir dir: File) {
        val pmd = File(dir, "all.xml").apply {
            writeText(
                """
                <ruleset>
                  <rule ref="category/java/design.xml/CyclomaticComplexity">
                    <properties><property name="violationSuppressXPath" value="." /></properties>
                  </rule>
                  <rule ref="category/java/codestyle.xml"><exclude name="CommentRequired" /></rule>
                </ruleset>
                """.trimIndent(),
            )
        }
        val qodana = File(dir, "qodana.yaml").apply {
            writeText(
                """
                exclude:
                  - name: All
                    paths:
                      - build-logic/build/generated-sources
                """.trimIndent(),
            )
        }
        val compiler = File(dir, "checks.cfg").apply {
            writeText(
                """
                -XepDisableAllChecks
                -Xep:NullAway:OFF
                -XepExcludedPaths:.*generated.*
                """.trimIndent(),
            )
        }
        val trivy = File(dir, ".trivyignore.yaml").apply {
            writeText(
                """
                vulnerabilities:
                  - id: CVE-1
                    paths:
                      - "usr/lib/example"
                    purls:
                      - "pkg:maven/com.example/example@1"
                    expired_at: 2027-01-01
                    statement: "Rationale: test; Approved by: @owner"
                """.trimIndent(),
            )
        }
        val scan = ConfigSuppressionScanner.scan(
            mapOf(
                "config/pmd/all.xml" to pmd,
                "config/qodana/qodana.yaml" to qodana,
                "config/errorprone/checks.cfg" to compiler,
                ".trivyignore.yaml" to trivy,
            ),
            today,
        )
        assertEquals(
            setOf(
                ConfigSuppression(
                    "config/pmd/all.xml",
                    "PMD.CyclomaticComplexity:violationSuppressXPath:sha256-cdb4ee2aea69cc6a83331bbe96dc2caa9a299d21329efb0336fc02a82e1839a8",
                ),
                ConfigSuppression("config/pmd/all.xml", "PMD.CommentRequired:exclude"),
                ConfigSuppression("config/qodana/qodana.yaml", "Qodana.All:build-logic/build/generated-sources"),
                ConfigSuppression("config/errorprone/checks.cfg", "ErrorProne:-XepDisableAllChecks"),
                ConfigSuppression("config/errorprone/checks.cfg", "ErrorProne.NullAway:OFF"),
                ConfigSuppression(
                    "config/errorprone/checks.cfg",
                    "ErrorProne:-XepExcludedPaths:sha256-26921999bf9eb623adbbfb37e7f0564baf958b1d5b69b1cf66ede7c102ed0970",
                ),
                ConfigSuppression(
                    ".trivyignore.yaml",
                    "Trivy.vulnerabilities.CVE-1:sha256-7d91fafb0bab2e643876e928f957e459b03e0b3e69634a920afe5dc1b0c00b48",
                ),
            ),
            scan.found,
        )
        assertEquals(emptyList(), scan.problems)
    }

    @Test
    fun configScannerRejectsIncompleteOrExpiredTrivyEntries(@TempDir dir: File) {
        val trivy = File(dir, ".trivyignore.yaml").apply {
            writeText(
                """
                - id: CVE-2
                  expired_at: 2026-01-01
                - id: CVE-3
                  expired_at: soon
                - expired_at: 2027-01-01
                """.trimIndent(),
            )
        }
        val scan = ConfigSuppressionScanner.scan(mapOf(".trivyignore.yaml" to trivy), today)
        val text = scan.problems.joinToString("\n")
        assertTrue("Trivy.CVE-2 expired_at 2026-01-01 has expired" in text, text)
        assertTrue("Trivy.CVE-2 needs a statement" in text, text)
        assertTrue("Trivy ignore entry needs an id" in text, text)
        assertTrue("Trivy.CVE-3 expired_at 'soon' is not an ISO-8601 date" in text, text)
    }

    @Test
    fun configScannerRejectsPathlessAndMalformedQodanaExclusions(@TempDir dir: File) {
        val qodana = File(dir, "qodana.yaml").apply {
            writeText(
                """
                exclude:
                  - name: All
                  - name: Inline
                    paths: [build/generated]
                  - name: Nested
                    paths:
                      - build/generated
                    extra: value
                  - name: BadInline
                    paths: [broken
                """.trimIndent(),
            )
        }
        val scan = ConfigSuppressionScanner.scan(mapOf("config/qodana/qodana.yaml" to qodana), today)
        val text = scan.problems.joinToString("\n")
        assertTrue("Qodana exclude 'All' needs paths" in text, text)
        assertTrue("Qodana exclude uses unsupported inline paths" in text, text)
        assertTrue("unsupported Qodana exclude field: extra: value" in text, text)
        assertEquals(
            setOf(
                ConfigSuppression("config/qodana/qodana.yaml", "Qodana.Inline:build/generated"),
                ConfigSuppression("config/qodana/qodana.yaml", "Qodana.Nested:build/generated"),
            ),
            scan.found,
        )
        val inline = File(dir, "inline.yaml").apply { writeText("exclude: []\n") }
        val inlineScan = ConfigSuppressionScanner.scan(mapOf("config/qodana/inline.yaml" to inline), today)
        assertTrue(
            inlineScan.problems.any { "unsupported inline Qodana exclude" in it },
            inlineScan.problems.toString(),
        )
    }

    @Test
    fun configScannerReadsIndentlessQodanaExcludeList(@TempDir dir: File) {
        val qodana = File(dir, "qodana.yaml").apply {
            writeText(
                """
                exclude:
                - name: All
                  paths:
                  - build-logic/build/generated-sources
                """.trimIndent(),
            )
        }
        val scan = ConfigSuppressionScanner.scan(mapOf("config/qodana/qodana.yaml" to qodana), today)
        assertEquals(
            setOf(ConfigSuppression("config/qodana/qodana.yaml", "Qodana.All:build-logic/build/generated-sources")),
            scan.found,
        )
        assertEquals(emptyList(), scan.problems)
    }

    @Test
    fun configScannerReadsQuotedQodanaKeyAndResolvesYamlScalars(@TempDir dir: File) {
        val escaped = "\\u0073rc"
        val qodana = File(dir, "qodana.yaml").apply {
            writeText(
                "\"exclude\":\n" +
                    "  - name: All\n" +
                    "    paths: ['$escaped', \"$escaped\"]\n" +
                    "  - name: Plain # comment\n" +
                    "    paths:\n" +
                    "      - src # trailing comment\n",
            )
        }
        val scan = ConfigSuppressionScanner.scan(mapOf("config/qodana/qodana.yaml" to qodana), today)
        assertEquals(
            setOf(
                ConfigSuppression("config/qodana/qodana.yaml", "Qodana.All:\\u0073rc"),
                ConfigSuppression("config/qodana/qodana.yaml", "Qodana.All:src"),
                ConfigSuppression("config/qodana/qodana.yaml", "Qodana.Plain:src"),
            ),
            scan.found,
        )
        assertEquals(emptyList(), scan.problems)
    }

    @Test
    fun configScannerRejectsUnsupportedYamlEscapes(@TempDir dir: File) {
        val qodana = File(dir, "qodana.yaml").apply {
            writeText(
                """
                exclude:
                  - name: All
                    paths: ["\q"]
                """.trimIndent(),
            )
        }
        val scan = ConfigSuppressionScanner.scan(mapOf("config/qodana/qodana.yaml" to qodana), today)
        assertTrue(
            scan.problems.any { "unsupported YAML escape" in it },
            scan.problems.toString(),
        )
    }

    @Test
    fun configScannerSeparatesTrivyScopesAndIgnoresNestedPurlItems(@TempDir dir: File) {
        val trivy = File(dir, ".trivyignore.yaml").apply {
            writeText(
                """
                - id: CVE-9
                  paths:
                    - "a"
                  purls:
                    - "pkg:maven/x/y@1"
                  expired_at: 2027-01-01
                  statement: "ok"
                - id: CVE-9
                  paths:
                    - "b"
                  expired_at: 2027-01-01
                  statement: "ok"
                """.trimIndent(),
            )
        }
        val scan = ConfigSuppressionScanner.scan(mapOf(".trivyignore.yaml" to trivy), today)
        val rules = scan.found.map { it.rule }
        assertEquals(2, rules.size)
        assertTrue(rules.all { it.startsWith("Trivy.CVE-9:") })
        assertEquals(2, rules.toSet().size)
        assertEquals(emptyList(), scan.problems)
    }

    @Test
    fun configScannerRejectsTrivyYamlAliases(@TempDir dir: File) {
        val trivy = File(dir, ".trivyignore.yaml").apply {
            writeText(
                """
                vulnerabilities:
                  - id: CVE-5
                    statement: &target "usr/lib/example"
                    paths:
                      - *target
                    expired_at: 2027-01-01
                """.trimIndent(),
            )
        }
        val scan = ConfigSuppressionScanner.scan(mapOf(".trivyignore.yaml" to trivy), today)
        val text = scan.problems.joinToString("\n")
        assertTrue("Trivy YAML anchors and aliases are unsupported" in text, text)
    }

    @Test
    fun configScannerReadsTrivyEntriesWithDashFirstFieldsAndIndentlessLists(@TempDir dir: File) {
        val trivy = File(dir, ".trivyignore.yaml").apply {
            writeText(
                """
                vulnerabilities:
                  - paths:
                    - "usr/lib/example"
                    id: CVE-8
                    expired_at: 2027-01-01
                    statement: |-
                      approved by owner
                  - statement: |-
                      approved by owner
                    id: CVE-10
                    expired_at: 2027-01-01
                """.trimIndent(),
            )
        }
        val scan = ConfigSuppressionScanner.scan(mapOf(".trivyignore.yaml" to trivy), today)
        assertEquals(emptyList(), scan.problems)
        assertEquals(
            setOf(
                ConfigSuppression(
                    ".trivyignore.yaml",
                    "Trivy.vulnerabilities.CVE-8:sha256-c9fe0f63c76e691b4ecfc95321f018e079bd28fec644899810c1076878df4981",
                ),
                ConfigSuppression(".trivyignore.yaml", "Trivy.vulnerabilities.CVE-10:global"),
            ),
            scan.found,
        )
    }

    @Test
    fun configScannerReadsTrivyTopLevelListUnderSection(@TempDir dir: File) {
        val trivy = File(dir, ".trivyignore.yaml").apply {
            writeText(
                """
                vulnerabilities:
                - id: CVE-11
                  paths:
                  - "usr/lib/example"
                  expired_at: 2027-01-01
                  statement: "ok"
                """.trimIndent(),
            )
        }
        val scan = ConfigSuppressionScanner.scan(mapOf(".trivyignore.yaml" to trivy), today)
        assertEquals(emptyList(), scan.problems)
        assertEquals(
            setOf(
                ConfigSuppression(
                    ".trivyignore.yaml",
                    "Trivy.vulnerabilities.CVE-11:sha256-c9fe0f63c76e691b4ecfc95321f018e079bd28fec644899810c1076878df4981",
                ),
            ),
            scan.found,
        )
    }

    @Test
    fun configScannerRejectsEmptyTrivyStatement(@TempDir dir: File) {
        val trivy = File(dir, ".trivyignore.yaml").apply {
            writeText(
                """
                - id: CVE-4
                  expired_at: 2027-01-01
                  statement: ""
                - id: CVE-6
                  expired_at: 2027-01-01
                  statement: # comment only
                """.trimIndent(),
            )
        }
        val scan = ConfigSuppressionScanner.scan(mapOf(".trivyignore.yaml" to trivy), today)
        val text = scan.problems.joinToString("\n")
        assertTrue("Trivy.CVE-4 needs a non-empty statement" in text, text)
        assertTrue("Trivy.CVE-6 needs a non-empty statement" in text, text)
    }

    @Test
    fun configScannerProtectsPmdConditionsAndCompilerPathExclusions(@TempDir dir: File) {
        fun pmd(value: String) = File.createTempFile("pmd", ".xml", dir).apply {
            writeText(
                """
                <ruleset>
                  <rule ref="category/java/design.xml/CyclomaticComplexity">
                    <properties><property name="violationSuppressXPath" value="$value" /></properties>
                  </rule>
                </ruleset>
                """.trimIndent(),
            )
        }
        fun compiler(value: String) = File.createTempFile("checks", ".cfg", dir).apply {
            writeText("-XepExcludedPaths:$value\n")
        }
        val first = ConfigSuppressionScanner.scan(
            mapOf(
                "config/pmd/all.xml" to pmd("a"),
                "config/errorprone/checks.cfg" to compiler("a"),
            ),
            today,
        )
        val second = ConfigSuppressionScanner.scan(
            mapOf(
                "config/pmd/all.xml" to pmd("b"),
                "config/errorprone/checks.cfg" to compiler("b"),
            ),
            today,
        )
        assertEquals(emptyList(), first.problems)
        assertEquals(emptyList(), second.problems)
        assertTrue(
            first.found.any { it.rule.startsWith("PMD.CyclomaticComplexity:violationSuppressXPath:sha256-") },
            first.found.toString(),
        )
        assertTrue(
            first.found.any { it.rule.startsWith("ErrorProne:-XepExcludedPaths:sha256-") },
            first.found.toString(),
        )
        assertTrue(first.found.map { it.rule }.toSet() != second.found.map { it.rule }.toSet())
    }

    @Test
    fun verifierMatchesConfigSuppressionsAgainstRegistry() {
        val registered = ConfigSuppression("config/pmd/all.xml", "PMD.X:exclude")
        val registry = Registry(
            emptyList(),
            emptyList(),
            emptyList(),
            emptyList(),
            listOf(ConfigEntry(registered.path, registered.rule, approval("PMD.X:exclude"))),
        )
        assertEquals(
            emptyList(),
            PolicyVerifier.verify(registry, emptySet(), today, sources, configFound = setOf(registered)),
        )
        val text = PolicyVerifier.verify(
            registry,
            emptySet(),
            today,
            sources,
            configFound = setOf(ConfigSuppression("config/qodana/qodana.yaml", "Qodana.All:generated")),
        ).joinToString("\n")
        assertTrue("config config/qodana/qodana.yaml Qodana.All:generated: suppression has no entry" in text, text)
        assertTrue("orphan config entry config/pmd/all.xml PMD.X:exclude" in text, text)
    }

    @Test
    fun parserReadsConfigEntries() {
        val file = File.createTempFile("policy", ".xml").apply {
            writeText(
                """
                <policyExceptions>
                  <config path="config/pmd/all.xml" rule="PMD.X:exclude" approvedBy="o" reviewBy="2027-01-01">reason</config>
                </policyExceptions>
                """.trimIndent(),
            )
        }
        val config = PolicyRegistryParser.parse(file).config.single()
        assertEquals("config/pmd/all.xml", config.path)
        assertEquals("PMD.X:exclude", config.rule)
        assertEquals("reason", config.approval.reason)
    }

    @Test
    fun rulesetReportsUnnecessarySuppressions(@TempDir dir: File) {
        var root: File? = File(System.getProperty("user.dir")).canonicalFile
        while (root != null && !File(root, "config/pmd/all.xml").isFile) root = root.parentFile
        val pmdDir = File(requireNotNull(root), "config/pmd")
        val source = File(dir, "Sample.java").apply {
            writeText(
                """
                package p;
                @SuppressWarnings("PMD.SystemPrintln")
                final class Sample {}
                """.trimIndent(),
            )
        }
        fun analyze(ruleset: File): Set<String> {
            val analysis = PmdAnalysis.create(PMDConfiguration().apply { setIgnoreIncrementalAnalysis(true) })
            return try {
                analysis.files().addFile(source.toPath())
                analysis.addRuleSet(RuleSetLoader().warnDeprecated(false).loadFromResource(ruleset.absolutePath))
                analysis.performAnalysisAndCollectReport().violations.map { it.rule.name }.toSet()
            } finally {
                analysis.close()
            }
        }
        assertTrue("UnnecessaryWarningSuppression" in analyze(File(pmdDir, "all.xml")))
    }

    @Test
    fun verifierAcceptsMatchingPolicyWithoutApproval() {
        val registered = ConfigSuppression("config/pmd/all.xml", "PMD.CommentDefaultAccessModifier:exclude")
        val registry = Registry(
            emptyList(),
            emptyList(),
            emptyList(),
            emptyList(),
            policy = listOf(PolicyEntry(registered.path, registered.rule, "policy reason")),
        )
        assertEquals(
            emptyList(),
            PolicyVerifier.verify(registry, emptySet(), today, sources, configFound = setOf(registered)),
        )
        assertEquals(
            emptyList(),
            PolicyVerifier.verify(registry, emptySet(), today.plusYears(5), sources, configFound = setOf(registered)),
        )
    }

    @Test
    fun verifierReportsPolicyProblemsAndConfigPolicyDuplicates() {
        val registered = ConfigSuppression("config/pmd/all.xml", "PMD.CommentDefaultAccessModifier:exclude")
        val entry = ConfigEntry(registered.path, registered.rule, approval(registered.rule))
        val registry = Registry(
            emptyList(),
            emptyList(),
            emptyList(),
            emptyList(),
            config = listOf(entry),
            policy = listOf(
                PolicyEntry(registered.path, registered.rule, "reason"),
                PolicyEntry("config/qodana/qodana.yaml", "Qodana.All:build-logic/build/generated-sources", "reason"),
                PolicyEntry("", "", ""),
            ),
        )
        val text = PolicyVerifier.verify(
            registry,
            emptySet(),
            today,
            sources,
            configFound = setOf(registered),
        ).joinToString("\n")
        assertTrue("duplicate config and policy" in text, text)
        assertTrue("orphan policy entry config/qodana/qodana.yaml" in text, text)
        assertTrue("policy entry : path is required" in text, text)
        assertTrue("policy entry : rule is required" in text, text)
        assertTrue("policy entry : reason is required" in text, text)
    }

    @Test
    fun verifierRejectsDuplicatePolicyEntriesAndUnknownSuppressions() {
        val registered = ConfigSuppression("config/pmd/all.xml", "PMD.CommentRequired:exclude")
        val policy = PolicyEntry(registered.path, registered.rule, "reason")
        val registry = Registry(
            emptyList(),
            emptyList(),
            emptyList(),
            emptyList(),
            policy = listOf(policy, policy),
        )
        val text = PolicyVerifier.verify(
            registry,
            emptySet(),
            today,
            sources,
            configFound = setOf(ConfigSuppression("config/pmd/all.xml", "PMD.CommentDefaultAccessModifier:exclude")),
        ).joinToString("\n")
        assertTrue("duplicate policy entry config/pmd/all.xml PMD.CommentRequired:exclude" in text, text)
        assertTrue("config config/pmd/all.xml PMD.CommentDefaultAccessModifier:exclude: suppression has no entry" in text, text)
        assertTrue("orphan policy entry config/pmd/all.xml PMD.CommentRequired:exclude" in text, text)
    }

    @Test
    fun verifierRejectsPolicyEntriesOutsideAllowlist() {
        val policy = listOf(
            PolicyEntry("config/pmd/all.xml", "PMD.UnusedAssignment:violationSuppressRegex:sha256-1", "reason"),
            PolicyEntry("config/qodana/qodana.yaml", "Qodana.All:src/main/java", "reason"),
            PolicyEntry("config/errorprone/checks.cfg", "ErrorProne.NullAway:OFF", "reason"),
            PolicyEntry(".trivyignore.yaml", "Trivy.vulnerabilities.CVE-1:global", "reason"),
        )
        val registry = Registry(emptyList(), emptyList(), emptyList(), emptyList(), policy = policy)
        val text = PolicyVerifier.verify(
            registry,
            emptySet(),
            today,
            sources,
            configFound = policy.map { ConfigSuppression(it.path, it.rule) }.toSet(),
        ).joinToString("\n")
        assertEquals(4, text.lines().count { "rule policy is not allowed" in it }, text)
    }

    @Test
    fun parserReadsPolicyEntriesWithoutApprovalAttributes() {
        val file = File.createTempFile("policy", ".xml").apply {
            writeText(
                """
                <policyExceptions>
                  <policy path="config/pmd/all.xml" rule="PMD.X:exclude">reason</policy>
                </policyExceptions>
                """.trimIndent(),
            )
        }
        val registry = PolicyRegistryParser.parse(file)
        val policy = registry.policy.single()
        assertEquals("config/pmd/all.xml", policy.path)
        assertEquals("PMD.X:exclude", policy.rule)
        assertEquals("reason", policy.reason)
        assertEquals(emptyList(), registry.problems)
    }

    @Test
    fun parserRejectsApprovalAttributesOnPolicyEntries() {
        val file = File.createTempFile("policy", ".xml").apply {
            writeText(
                """
                <policyExceptions>
                  <policy path="config/pmd/all.xml" rule="PMD.X:exclude" approvedBy="o" reviewBy="2027-01-01">reason</policy>
                </policyExceptions>
                """.trimIndent(),
            )
        }
        val problems = PolicyRegistryParser.parse(file).problems.joinToString("\n")
        assertTrue("<policy> has unknown attribute 'approvedBy'" in problems, problems)
        assertTrue("<policy> has unknown attribute 'reviewBy'" in problems, problems)
    }
}
