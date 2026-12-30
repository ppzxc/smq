package io.github.ppzxc.smq;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;

class DocumentationPolicyTest {
    private static final Path ROOT = Path.of("").toAbsolutePath();
    private static final Pattern ADR_FILE = Pattern.compile("(\\d{4})-[a-z0-9-]+\\.md");
    private static final Pattern LINK = Pattern.compile("\\[[^]]+\\]\\(([^)]+)\\)");
    private static final Pattern CODE = Pattern.compile("`([^`]+)`");
    private static final Set<String> MADR_H2 = Set.of(
            "Context and Problem Statement",
            "Decision Drivers",
            "Considered Options",
            "Decision Outcome",
            "Pros and Cons of the Options",
            "More Information");
    private static final Set<String> MADR_H3 = Set.of("Consequences", "Confirmation");
    private static final Set<String> METADATA =
            Set.of("status", "date", "decision-makers", "consulted", "informed", "type", "tags");
    private static final Set<String> REQUIRED_METADATA = Set.of("status", "date", "decision-makers");

    @Test
    void adrsFollowMadr4() throws IOException {
        final List<Path> adrs;
        final List<String> problems;
        problems = new ArrayList<>();
        try (Stream<Path> files = Files.list(ROOT.resolve("docs/adr"))) {
            adrs = files.filter(path -> path.toString().endsWith(".md"))
                    .sorted()
                    .toList();
        }
        if (adrs.isEmpty()) {
            problems.add("ADR files must exist.");
        }
        for (int i = 0; i < adrs.size(); i++) {
            final Path adr;
            final String name;
            adr = adrs.get(i);
            name = Objects.requireNonNull(adr.getFileName()).toString();
            if (!ADR_FILE.matcher(name).matches()) {
                problems.add("Bad ADR filename: " + name);
            }
            if (!name.startsWith(String.format(Locale.ROOT, "%04d-", i + 1))) {
                problems.add("ADR numbering must be contiguous: " + name);
            }
            validateAdr(adr, problems);
        }
        assertTrue(problems.isEmpty(), () -> String.join("\n", problems));
    }

    @Test
    void localMarkdownLinksResolve() throws IOException {
        for (final Path file : markdownFiles()) {
            final Matcher links;
            links = LINK.matcher(Files.readString(file));
            while (links.find()) {
                final String target;
                final String path;
                final Path resolved;
                target = links.group(1).trim();
                if (target.startsWith("http://")
                        || target.startsWith("https://")
                        || target.startsWith("mailto:")
                        || target.startsWith("#")) {
                    continue;
                }
                path = target.split("#", 2)[0];
                if (path.isEmpty()) {
                    continue;
                }
                resolved = path.startsWith("/")
                        ? ROOT.resolve(path.substring(1))
                        : file.resolveSibling(path).normalize();
                assertTrue(Files.exists(resolved), () -> file + " -> " + target);
            }
        }
    }

    @Test
    void referencedRepoPathsExist() throws IOException {
        final List<Path> files;
        files = new ArrayList<>();
        files.add(ROOT.resolve("AGENTS.md"));
        files.add(ROOT.resolve("README.md"));
        files.add(ROOT.resolve("README.ko.md"));
        try (Stream<Path> adrs = Files.list(ROOT.resolve("docs/adr"))) {
            adrs.filter(path -> path.toString().endsWith(".md")).forEach(files::add);
        }
        for (final Path file : files) {
            final Matcher code;
            code = CODE.matcher(Files.readString(file));
            while (code.find()) {
                final String token;
                token = code.group(1);
                if (!isRepoPath(token)) {
                    continue;
                }
                assertTrue(Files.exists(ROOT.resolve(token)), () -> file + " -> " + token);
            }
        }
    }

    @Test
    void agentContextFilesStaySmallAndOperational() throws IOException {
        final Path agents;
        final String text;
        final long agentBytes;
        final List<String> problems;
        agents = ROOT.resolve("AGENTS.md");
        text = Files.readString(agents);
        agentBytes = Files.size(agents);
        problems = new ArrayList<>();
        if (agentBytes > 700) {
            problems.add("AGENTS.md is " + agentBytes + " bytes");
        }
        for (final String required : List.of(
                "docs/agents/issue-tracker.md",
                "docs/agents/triage-labels.md",
                "docs/agents/domain.md",
                "GLOSSARY.md",
                "docs/adr/")) {
            if (!text.contains(required)) {
                problems.add("AGENTS.md must point to " + required);
            }
        }
        for (final String forbidden :
                List.of("NullAway", "JSpecify", "@Nullable", "SuppressWarnings", "spotlessApply")) {
            if (text.contains(forbidden)) {
                problems.add("AGENTS.md must not restate " + forbidden);
            }
        }
        assertTrue(problems.isEmpty(), () -> String.join("\n", problems));
    }

    @Test
    void mattPocockDocsRemain() throws IOException {
        final List<String> problems;
        problems = new ArrayList<>();
        for (final String path : List.of(
                "GLOSSARY.md",
                "docs/agents/domain.md",
                "docs/agents/issue-tracker.md",
                "docs/agents/triage-labels.md")) {
            final Path file;
            file = ROOT.resolve(path);
            if (Files.notExists(file)) {
                problems.add(path + " must remain");
            } else if (Files.size(file) == 0) {
                problems.add(path + " must not be empty");
            }
        }
        assertTrue(problems.isEmpty(), () -> String.join("\n", problems));
    }

    @Test
    void skillLivesInAgentsDirectory() {
        final boolean skillPresent;
        final boolean oldSkillGone;
        skillPresent = Files.isRegularFile(ROOT.resolve(".agents/skills/verify-sqlite-lease/SKILL.md"));
        oldSkillGone = !Files.exists(ROOT.resolve(".claude/skills/verify-sqlite-lease/SKILL.md"));
        assertTrue(
                skillPresent && oldSkillGone, () -> "skillPresent=" + skillPresent + ", oldSkillGone=" + oldSkillGone);
    }

    private static List<Path> markdownFiles() throws IOException {
        final List<Path> files;
        files = new ArrayList<>();
        for (final String root : List.of("AGENTS.md", "README.md", "README.ko.md", "GLOSSARY.md", "docs", ".agents")) {
            final Path path;
            path = ROOT.resolve(root);
            if (Files.isRegularFile(path)) {
                files.add(path);
            } else if (Files.isDirectory(path)) {
                try (Stream<Path> tree = Files.walk(path)) {
                    tree.filter(candidate -> candidate.toString().endsWith(".md"))
                            .forEach(files::add);
                }
            }
        }
        return files;
    }

    private static boolean isRepoPath(final String token) {
        if (!(token.startsWith("docs/")
                || token.startsWith("config/")
                || token.startsWith("src/")
                || token.startsWith("build-logic/")
                || token.startsWith(".github/")
                || token.startsWith(".agents/")
                || token.startsWith("gradle/"))) {
            return false;
        }
        return !token.contains("*") && !token.contains("<") && !token.contains(">") && !token.contains(" ");
    }

    private static void validateAdr(final Path file, final List<String> problems) throws IOException {
        final String text;
        final int end;
        final Map<String, String> metadata;
        final String status;
        text = Files.readString(file);
        end = frontMatterEnd(file, text, problems);
        if (end < 0) {
            return;
        }
        metadata = frontMatter(text.substring(4, end));
        validateMetadata(file, metadata, problems);
        status = metadata.getOrDefault("status", "");
        validateStatus(file, status, problems);
        validateDate(file, metadata.getOrDefault("date", ""), problems);
        if (metadata.getOrDefault("decision-makers", "").isBlank()) {
            problems.add(file + " needs decision-makers");
        }
        validateBody(file, text, problems);
        validateSupersession(file, status, problems);
    }

    private static int frontMatterEnd(final Path file, final String text, final List<String> problems) {
        final int end;
        if (!text.startsWith("---\n")) {
            problems.add(file + " needs YAML front matter");
            return -1;
        }
        end = text.indexOf("\n---\n", 4);
        if (end < 0) {
            problems.add(file + " has unterminated front matter");
            return -1;
        }
        return end;
    }

    private static void validateMetadata(
            final Path file, final Map<String, String> metadata, final List<String> problems) {
        if (!metadata.keySet().containsAll(REQUIRED_METADATA)) {
            problems.add(file + " metadata " + metadata.keySet());
        }
        if (!METADATA.containsAll(metadata.keySet())) {
            problems.add(file + " has unknown metadata " + metadata.keySet());
        }
    }

    private static void validateStatus(final Path file, final String status, final List<String> problems) {
        if (!status.matches("proposed|rejected|accepted|deprecated|superseded by ADR-\\d{4}")) {
            problems.add(file + " has invalid status " + status);
        }
    }

    private static void validateDate(final Path file, final String date, final List<String> problems) {
        try {
            LocalDate.parse(date);
        } catch (final DateTimeParseException e) {
            problems.add(file + " has invalid date");
        }
    }

    private static void validateBody(final Path file, final String text, final List<String> problems) {
        if (text.lines().filter(line -> line.startsWith("# ")).count() != 1) {
            problems.add(file + " needs one H1");
        }
        for (final String section : List.of(
                "Context and Problem Statement",
                "Considered Options",
                "Decision Outcome",
                "Consequences",
                "Confirmation")) {
            if (!text.contains("\n" + headingPrefix(section) + section + "\n")) {
                problems.add(file + " needs " + section);
            }
        }
        if (!text.contains("We chose option")) {
            problems.add(file + " must state the chosen option");
        }
        validateHeadings(file, text, problems);
    }

    private static String headingPrefix(final String section) {
        return "Consequences".equals(section) || "Confirmation".equals(section) ? "### " : "## ";
    }

    private static void validateSupersession(final Path file, final String status, final List<String> problems)
            throws IOException {
        final String id;
        if (!status.startsWith("superseded by ADR-")) {
            return;
        }
        id = status.substring("superseded by ADR-".length());
        try (Stream<Path> siblings = Files.list(file.getParent())) {
            if (siblings.noneMatch(path ->
                    Objects.requireNonNull(path.getFileName()).toString().startsWith(id + "-"))) {
                problems.add(file + " references missing " + status);
            }
        }
    }

    private static Map<String, String> frontMatter(final String frontMatter) {
        final Map<String, String> values;
        values = new LinkedHashMap<>();
        for (final String line : frontMatter.lines().toList()) {
            final int colon;
            colon = line.indexOf(':');
            if (colon > 0) {
                values.put(
                        line.substring(0, colon).trim(),
                        line.substring(colon + 1).trim());
            }
        }
        return values;
    }

    private static void validateHeadings(final Path file, final String text, final List<String> problems) {
        boolean prosAndCons;
        prosAndCons = false;
        for (final String line : text.lines().toList()) {
            if (line.startsWith("## ")) {
                final String heading;
                heading = line.substring(3).trim();
                if (!MADR_H2.contains(heading)) {
                    problems.add(file + " has non-MADR H2 " + heading);
                }
                prosAndCons = "Pros and Cons of the Options".equals(heading);
            } else if (line.startsWith("### ") && !prosAndCons) {
                final String heading;
                heading = line.substring(4).trim();
                if (!MADR_H3.contains(heading)) {
                    problems.add(file + " has non-MADR H3 " + heading);
                }
            }
        }
    }
}
