package io.github.ppzxc.smq;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Stream;
import org.eclipse.jdt.core.JavaCore;
import org.eclipse.jdt.core.dom.AST;
import org.eclipse.jdt.core.dom.ASTParser;
import org.eclipse.jdt.core.dom.AbstractTypeDeclaration;
import org.eclipse.jdt.core.dom.Comment;
import org.eclipse.jdt.core.dom.CompilationUnit;
import org.eclipse.jdt.core.dom.ImportDeclaration;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class CommentPolicyTest {
    @Test
    @DisplayName("모든 main 및 test Java 소스가 구현 주석 정책을 따른다")
    void allJavaSourcesFollowTheCommentPolicy() throws IOException {
        final List<String> violations;
        violations = new ArrayList<>();
        for (final String sourceRoot : List.of("src/main/java", "src/test/java")) {
            final Path root;
            root = Path.of(sourceRoot);
            if (!Files.exists(root)) {
                continue;
            }
            try (Stream<Path> files = Files.walk(root)) {
                files.filter(path -> path.toString().endsWith(".java"))
                        .filter(path -> !isGenerated(path))
                        .sorted(Comparator.naturalOrder())
                        .forEach(path -> violations.addAll(violations(path, read(path))));
            }
        }
        assertTrue(violations.isEmpty(), "Comment policy violations: " + String.join("\n", violations));
    }

    @Test
    @DisplayName("문자열과 텍스트 블록 안의 주석 표시는 무시한다")
    void commentMarkersInsideStringsAreIgnored() {
        final String source;
        source = "class Example { String text = \"// text\"; String block = \"\"\"\n/* text */\n\"\"\"; }";
        assertTrue(violations(Path.of("Example.java"), source).isEmpty(), "String contents are not comments");
    }

    @Test
    @DisplayName("Java 25 모듈 지시문을 원본 그대로 파싱한다")
    void parsesJava25ModuleDescriptor() {
        final String source;
        source = "module sample { requires static transitive org.jspecify; }";
        assertTrue(violations(Path.of("module-info.java"), source).isEmpty(), "Java 25 module syntax parses");
    }

    @Test
    @DisplayName("Java 25 암시적 클래스 문법을 파싱한다")
    void parsesJava25ImplicitClass() {
        final String source;
        source = "void main() {}";
        assertTrue(violations(Path.of("Example.java"), source).isEmpty(), "Java 25 implicit class syntax parses");
    }

    @Test
    @DisplayName("라이선스 고지 하나를 첫 선언 전에 허용한다")
    void allowsOneLegalNoticeBeforeFirstDeclaration() {
        final String source;
        source = "/* Licensed under Apache License. */\npackage sample; class Example {}";
        assertTrue(violations(Path.of("Example.java"), source).isEmpty(), "First legal notice is allowed");
    }

    @Test
    @DisplayName("package-info의 패키지 문서를 허용한다")
    void allowsPackageDocumentation() {
        assertTrue(
                violations(Path.of("package-info.java"), "/** Package docs */ package sample;")
                        .isEmpty(),
                "Package documentation is allowed");
    }

    @Test
    @DisplayName("애너테이션이 있는 package-info의 패키지 문서를 허용한다")
    void allowsAnnotatedPackageDocumentation() {
        assertTrue(
                violations(
                                Path.of("package-info.java"),
                                "/** Package docs */ @org.jspecify.annotations.NullMarked package sample;")
                        .isEmpty(),
                "Annotated package documentation is allowed");
    }

    @Test
    @DisplayName("두 번째 라이선스 주석은 금지한다")
    void rejectsAdditionalLegalNotice() {
        final String source;
        source = "/* Copyright Example */\n/* Copyright Other */\nclass Example {}";
        assertEquals(1, violations(Path.of("Example.java"), source).size(), "Only one legal notice is allowed");
    }

    @Test
    @DisplayName("TODO가 있는 패키지 문서는 금지한다")
    void rejectsTodoInPackageDocumentation() {
        assertEquals(
                1,
                violations(Path.of("package-info.java"), "/** TODO: remove */ package sample;")
                        .size(),
                "TODO package documentation is forbidden");
    }

    @Test
    @DisplayName("공개 API Javadoc을 금지한다")
    void rejectsPublicApiJavadoc() {
        assertEquals(
                1,
                violations(Path.of("Example.java"), "/** Public API */ public class Example {}")
                        .size(),
                "API Javadoc remains forbidden");
    }

    @Test
    @DisplayName("위반 위치를 파일과 줄 번호로 표시한다")
    void reportsViolationPathAndLine() {
        assertEquals(
                List.of("Example.java:2: STYLE-011 implementation comment is forbidden"),
                violations(Path.of("Example.java"), "class Example {\n  // forbidden\n}"),
                "Violation includes source location");
    }

    private static List<String> violations(final Path path, final String source) {
        final ASTParser parser;
        final String normalizedPath;
        final CompilationUnit unit;
        final List<String> errors;
        parser = ASTParser.newParser(AST.getJLSLatest());
        parser.setKind(ASTParser.K_COMPILATION_UNIT);
        parser.setSource(source.toCharArray());
        normalizedPath = path.toString().replace('\\', '/');
        parser.setUnitName(normalizedPath.substring(normalizedPath.lastIndexOf('/') + 1));
        parser.setCompilerOptions(Map.of(
                JavaCore.COMPILER_SOURCE, JavaCore.VERSION_25,
                JavaCore.COMPILER_DOC_COMMENT_SUPPORT, JavaCore.ENABLED));
        unit = (CompilationUnit) parser.createAST(null);
        errors = parseErrors(unit);
        if (!errors.isEmpty()) {
            throw new IllegalArgumentException(path + ": Java parse failed: " + String.join("; ", errors));
        }
        return commentViolations(path, source, unit);
    }

    private static List<String> parseErrors(final CompilationUnit unit) {
        final List<String> errors;
        errors = new ArrayList<>();
        for (final var problem : unit.getProblems()) {
            if (problem.isError()) {
                errors.add(problem.getMessage());
            }
        }
        return errors;
    }

    private static List<String> commentViolations(final Path path, final String source, final CompilationUnit unit) {
        final int firstDeclaration;
        final List<?> comments;
        final List<String> violations;
        boolean licenseSeen;
        firstDeclaration = firstDeclaration(unit);
        comments = unit.getCommentList();
        violations = new ArrayList<>();
        licenseSeen = false;
        for (final Object value : comments) {
            final Comment comment;
            final String text;
            final String lower;
            comment = (Comment) value;
            text = source.substring(comment.getStartPosition(), comment.getStartPosition() + comment.getLength());
            lower = text.toLowerCase(Locale.ROOT);
            if (isLicenseComment(comment, lower, firstDeclaration, licenseSeen)) {
                licenseSeen = true;
            } else if (lower.contains("todo") || lower.contains("fixme") || !isPackageJavadoc(path, unit, comment)) {
                violations.add(path + ":" + unit.getLineNumber(comment.getStartPosition())
                        + ": STYLE-011 implementation comment is forbidden");
            }
        }
        return violations;
    }

    private static boolean isLicenseComment(
            final Comment comment, final String lower, final int firstDeclaration, final boolean licenseSeen) {
        return !comment.isLineComment()
                && !licenseSeen
                && comment.getStartPosition() < firstDeclaration
                && !lower.contains("todo")
                && !lower.contains("fixme")
                && lower.matches(
                        "(?s)/\\*+\\s*(?:\\*\\s*)?(?:copyright\\b|spdx-license-identifier:|all rights reserved\\b|licensed under\\b).*");
    }

    private static int firstDeclaration(final CompilationUnit unit) {
        int first;
        first = Integer.MAX_VALUE;
        if (unit.getPackage() != null) {
            first = Math.min(first, unit.getPackage().getStartPosition());
        }
        if (unit.getModule() != null) {
            first = Math.min(first, unit.getModule().getStartPosition());
        }
        for (final Object declaration : unit.imports()) {
            first = Math.min(first, ((ImportDeclaration) declaration).getStartPosition());
        }
        for (final Object declaration : unit.types()) {
            first = Math.min(first, ((AbstractTypeDeclaration) declaration).getStartPosition());
        }
        return first;
    }

    private static boolean isPackageJavadoc(final Path path, final CompilationUnit unit, final Comment comment) {
        final String normalizedPath;
        normalizedPath = path.toString().replace('\\', '/');
        return ("package-info.java".equals(normalizedPath) || normalizedPath.endsWith("/package-info.java"))
                && unit.getPackage() != null
                && Objects.equals(unit.getPackage().getJavadoc(), comment);
    }

    private static boolean isGenerated(final Path path) {
        final String normalized;
        normalized = path.toString().replace('\\', '/');
        return normalized.contains("/generated/") || normalized.contains("/generated-sources/");
    }

    private static String read(final Path path) {
        try {
            return Files.readString(path);
        } catch (final IOException e) {
            throw new IllegalStateException("Could not read " + path, e);
        }
    }
}
