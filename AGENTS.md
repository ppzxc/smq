# smq

## Java changes

- Run `./gradlew spotlessApply check` before handoff. See the [Java quality checks](docs/agents/java-quality-checks.md) when investigating failures.
- Keep main code under the JSpecify nullness default. Mark only supported nullable type uses in the public API and retain runtime null checks.
- Scope each suppression to the narrowest element. Record its reason, approver, and review date exclusively in the [exception registry](config/policy/policy-exceptions.xml). [ADR 0020](docs/adr/0020-policy-exceptions-live-in-a-checked-registry.md)

---

## Agent skills

### Issue tracker

GitHub Issues (ppzxc/smq), managed via the `gh` CLI. See `docs/agents/issue-tracker.md`.

### Triage labels

Default five-role vocabulary (needs-triage, needs-info, ready-for-agent, ready-for-human, wontfix). See `docs/agents/triage-labels.md`.

### Domain docs

Single-context: `GLOSSARY.md` and `docs/adr/` at the repo root. See `docs/agents/domain.md`.
