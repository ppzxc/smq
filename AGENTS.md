# smq

## Agent skills

### Issue tracker

GitHub Issues (ppzxc/smq), managed via the `gh` CLI. See `docs/agents/issue-tracker.md`.

### Triage labels

Default five-role vocabulary (needs-triage, needs-info, ready-for-agent, ready-for-human, wontfix). See `docs/agents/triage-labels.md`.

### Domain docs

Single-context: `GLOSSARY.md` and `docs/adr/` at the repo root. See `docs/agents/domain.md`.

### Static analysis

For Java changes, apply the configured formatter before handing off. Keep main code under the JSpecify nullness default; mark only supported nullable type uses in the public API and retain runtime null checks. Place any suppression on the narrowest applicable element and record it in `config/policy/policy-exceptions.xml` with a reason, approver, and review date (ADR 0020); do not explain it in a comment.

Run `./gradlew spotlessApply` to format Java sources. `./gradlew check` runs Spotless, PMD, SpotBugs, Error Prone, and NullAway. Compiler warnings fail main compilation; tests retain their existing error level.
