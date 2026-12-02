# Java quality check mapping

The `smq.java-quality` Gradle convention plugin owns the versions and settings in this table. The checks run through the existing `check` task on local, Linux, and Windows builds.

| SPEC ID | Check | Applied source sets | Enforcement |
| --- | --- | --- | --- |
| TOOL-001, STYLE-008 | javac `-Xlint:unchecked` | main, test | warnings fail main compilation; errors fail test |
| TOOL-001, STYLE-008 | javac `-Xlint:rawtypes` | main, test | warnings fail main compilation; errors fail test |
| OBJ-001 | Error Prone `ArrayEquals` | main, test | error |
| OBJ-002 | Error Prone `ArrayToString` | main, test | error |
| OBJ-003 | Error Prone `EqualsIncompatibleType` | main, test | error |
| OBJ-004 | Error Prone `EqualsHashCode` | main, test | error |
| OBJ-005 | Error Prone `EnumOrdinal` | main, test | error |
| OBJ-006 | Error Prone `ModifyCollectionInEnhancedForLoop` | main, test | error |
| OBJ-007 | Error Prone `ModifySourceCollectionInStream` | main, test | error |
| OBJ-010 | Error Prone `NarrowCalculation` | main, test | error |
| OBJ-010 | Error Prone `NarrowingCompoundAssignment` | main, test | error |
| OBJ-010 | Error Prone `FloatingPointLiteralPrecision`, `IntLongMath`, `TimeUnitConversionChecker` | main, test | error |
| OBJ-011 | Error Prone `DefaultLocale` | main, test | error |
| OBJ-012 | Error Prone `DefaultCharset` | main, test | error |
| ERR-008 | Error Prone `UnusedException` | main, test | error |
| ERR-007 | Error Prone `CatchAndPrintStackTrace` | main, test | error |
| CON-002 | Error Prone `FutureReturnValueIgnored`, `WaitNotInLoop` | main, test | error |
| CON-002 | Error Prone `LockNotBeforeTry`, `NonAtomicVolatileUpdate`, `SynchronizeOnNonFinalField` | main, test | error |
| CON-002 | Error Prone `InterruptedExceptionSwallowed` | main | error |
| | Error Prone `JavaTimeDefaultTimeZone`, `MissingFail` | main, test | error |
| Multiple | [PMD MUST rules](../../config/pmd/must.xml) | main, test | any violation fails the build |
| Multiple | [PMD SHOULD rules](../../config/pmd/should.xml) | main, test | any violation fails the build |
| TOOL-003 | SpotBugs 4.10.5 with maximum effort and low confidence threshold | main, test | findings fail the build; test uses `config/spotbugs/exclude-test.xml` |
| NUL-001 | NullAway / JSpecify | main, test | error; only `@NullMarked` code; explicit nullness marking required in main |
| STYLE-002 | Spotless with Palantir Java Format 2.103.0 | src main, test Java | `spotlessCheck` is part of `check` |

Error Prone 2.51.0 runs its default checks and the explicitly adopted checks. Main compilation treats warnings as errors; test compilations retain their existing error levels and Korean test scenario names. `InterruptedExceptionSwallowed` is an error in main.

For additional disabled-by-default checks and suggestions, run `./gradlew --rerun-tasks compileJava -PextendedErrorProne`. Diagnostics appear in the console and Gradle problems report (`build/reports/problems/problems-report.html`); this optional compilation can fail on diagnostics. Omit the property for the normal gate.

NullAway 0.14.3 is an error in `main` and `test`; explicit JSpecify nullness marking is required in `main` only. Test classes inherit `@NullMarked` from the main package of the same name, and `HandleTestAssertionLibraries` is on. A test that passes `null` on purpose uses `Nulls.nullValue()`, whose one suppression is in the registry. Public nullable contracts, runtime null checks, and the non-blocking CodeQL operating policy remain as specified in [ADR 0011](../adr/0011-static-analysis-is-strict-in-main-and-advisory-in-code-scanning.md).

Test fixtures retain narrowly scoped PMD suppressions for behavior that the tests or their callers require:

- `SystemPrintln` preserves subprocess readiness/output protocols and the concurrency test's diagnostic output.
- `AvoidThrowingRawExceptionTypes` preserves the fixture's existing exception type and cause when a worker or fake executor fails.
- `UseTryWithResources` permits a snapshot race test to call `close` at its intentional synchronization point and again during cleanup.
- `UnusedLocalVariable` permits samplers to remain open for the body of their try-with-resources, even though the variable itself is not read.
- `DoNotCallGarbageCollectionExplicitly` is necessary to probe weakly reachable records during a session.

## PMD enforcement and reports

PMD 7.29.0 analyzes `main` and `test`, excluding `module-info.java`. The [MUST ruleset](../../config/pmd/must.xml) contains 86 built-in rule IDs, grouped as follows:

| PMD category | MUST rules |
| --- | ---: |
| bestpractices | 21 |
| codestyle | 7 |
| design | 6 |
| errorprone | 40 |
| multithreading | 5 |
| performance | 5 |
| security | 2 |

Both adopted PMD rulesets cover priorities 1 through 5. Violations fail their respective tasks in both source sets. Run `./gradlew --continue pmdMain pmdTest pmdMainShould pmdTestShould` to collect the gate reports.

Run `./gradlew pmdMainAll pmdTestAll` for the separate, non-blocking report of all eight Java categories at priorities 1–5. Its ruleset excludes `LoosePackageCoupling`, which requires a project-specific list, and `CommentDefaultAccessModifier` and `CommentRequired`, which conflict with the comment policy, and `PrematureDeclaration`, which conflicts with the adopted block-start declaration rule. The XML and HTML reports are under `build/reports/pmd/`, with task names distinguishing the gate and extended reports. Linux and Windows CI upload gate HTML reports as `linux-pmd-report` and `windows-pmd-report`.

Every `@SuppressWarnings` needs an approved entry in [`config/policy/policy-exceptions.xml`](../../config/policy/policy-exceptions.xml), which is the only place exceptions are recorded (ADR 0020). `verifyPolicyExceptions` runs in `check`. It rejects a suppression without an entry, an entry without a suppression, duplicates, a blank reason or approver, an expired `reviewBy`, a `reviewBy` more than a year away, and a blanket `@SuppressWarnings("PMD")`. It reruns when the date changes. Rename or move a suppressed member and the build fails until the entry follows it.

`scoped` entries exclude a PMD rule from a whole source set. `generatePolicyRuleSets` writes one ruleset per source set and kind under `build/policy-exceptions/pmd/`, each referencing the MUST, SHOULD, or all ruleset with the scoped rules excluded, and the PMD tasks use those files. The three scoped test rules therefore no longer report new violations in `test`.

## SpotBugs report

Run `./gradlew spotbugsMain` to analyze the compiled production classes with SpotBugs 4.10.5. It uses maximum analysis effort and reports findings down to low confidence. The existing `check` task also runs it. Findings without an exclusion registered in `config/policy/policy-exceptions.xml` (`spotbugs` entries) fail the build and appear in `build/reports/spotbugs/main.html`.

`spotbugsTest` analyzes the compiled test classes the same way and writes `build/reports/spotbugs/test.html`. Its filter, `config/spotbugs/exclude-test.xml`, drops only patterns that are noise in tests (`throws Exception`, ignored results of assertions, casts of fixture results, fixture SQL). Each `<Match>` is recorded in the registry like any other. `verifyPolicyExceptions` checks both filters. Linux and Windows CI upload that report as `linux-spotbugs-report` and `windows-spotbugs-report`, respectively.

## STYLE-011 comment policy

`pmdMainComments` and `pmdTestComments` enforce STYLE-011 through the PMD 7 Java rule in `build-logic/pmd-rules`; both tasks and the rule tests run in `check`. Generated source directories are excluded. Javadoc on API declarations is forbidden until a public API documentation policy is agreed; package documentation remains permitted. PMD 7.29 cannot parse both modifiers on the module descriptor’s `requires static transitive` directive, so the comment task analyzes a copy with one modifier blanked while preserving line and column positions. Parsing errors fail the task. Reports identify STYLE-011 and the file and line. Spotless does not configure `toggleOffOn()`, so neither toggle is currently accepted. If enabled, configure the rule's `spotlessToggles` property together with Spotless and use matched pairs.

Suppression reasons, including Error Prone ones, live in the registry and not in comments, so STYLE-011 has no exception for them.

### PMD SHOULD test baseline (#247)

On Linux with JDK 25, integration commit `aab13e0` reported 89 violations in
`pmdTestShould`: 52 CloseResource, 14 UnnecessaryWarningSuppression,
13 AvoidCatchingGenericException, 6 CognitiveComplexity, 2 CyclomaticComplexity,
and 2 UnitTestShouldIncludeAssert. The XML and HTML reports identify each location.
The findings were resolved or addressed with narrowly scoped, justified exceptions before the test gate was enabled.
