package io.github.ppzxc.gradle.policy

import java.io.File
import java.nio.file.Files
import java.time.LocalDate
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue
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
    fun generatedRulesetsExcludeScopedRulesOnlyWhenTheBaseContainsThem(@TempDir dir: File) {
        val project = ProjectBuilder.builder().withProjectDir(dir).build()
        val task = project.tasks.register("generateRules", GeneratePolicyRuleSets::class.java).get()
        val errorProne = "category/java/errorprone.xml"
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
        task.must.set(base("must", "$errorProne/AvoidDecimalLiteralsInBigDecimalConstructor"))
        task.should.set(base("should", "$errorProne/$rule"))
        task.all.set(base("all", errorProne))
        task.sourceSets.set(listOf("main", "test"))
        val generated = File(dir, "generated")
        task.outputDir.set(generated)

        task.generate()

        val exclusion = "<exclude name=\"$rule\""
        val excluding = generated.listFiles().orEmpty().filter { exclusion in it.readText() }.map { it.name }.toSet()
        assertEquals(setOf("test-should.xml", "test-all.xml"), excluding)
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
}
