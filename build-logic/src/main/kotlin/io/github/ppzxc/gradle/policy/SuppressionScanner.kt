package io.github.ppzxc.gradle.policy

import com.sun.source.tree.AnnotationTree
import com.sun.source.tree.AssignmentTree
import com.sun.source.tree.ClassTree
import com.sun.source.tree.CompilationUnitTree
import com.sun.source.tree.ExpressionTree
import com.sun.source.tree.IdentifierTree
import com.sun.source.tree.LiteralTree
import com.sun.source.tree.MemberSelectTree
import com.sun.source.tree.MethodTree
import com.sun.source.tree.ModifiersTree
import com.sun.source.tree.NewArrayTree
import com.sun.source.tree.VariableTree
import com.sun.source.util.JavacTask
import com.sun.source.util.TreePath
import com.sun.source.util.TreePathScanner
import java.io.File
import java.nio.charset.StandardCharsets
import javax.tools.DiagnosticCollector
import javax.tools.JavaFileObject
import javax.tools.ToolProvider

data class Found(val path: String, val sourceSet: String, val member: String, val rule: String)

data class ScanResult(val found: Set<Found>, val problems: List<String>)

object SuppressionScanner {
    private val TYPE_ANNOTATION = Regex("@[\\w.]+(\\([^)]*\\))?\\s*")

    fun scan(files: Map<String, File>, sourceSetOf: (String) -> String): ScanResult {
        if (files.isEmpty()) return ScanResult(emptySet(), emptyList())
        val compiler = ToolProvider.getSystemJavaCompiler() ?: error("a JDK is required to scan Java sources")
        val diagnostics = DiagnosticCollector<JavaFileObject>()
        val found = linkedSetOf<Found>()
        val problems = mutableListOf<String>()
        compiler.getStandardFileManager(diagnostics, null, StandardCharsets.UTF_8).use { fileManager ->
            val byAbsolute = files.entries.associate { it.value.absoluteFile.toPath().normalize() to it.key }
            val units = fileManager.getJavaFileObjectsFromFiles(files.values)
            val task = compiler.getTask(null, fileManager, diagnostics, listOf("-proc:none"), null, units) as JavacTask
            for (unit in task.parse()) {
                val path = byAbsolute.getValue(File(unit.sourceFile.toUri()).toPath().normalize())
                Visitor(path, sourceSetOf(path), found, problems).scan(TreePath(unit), null)
            }
        }
        diagnostics.diagnostics
            .filter { it.kind == javax.tools.Diagnostic.Kind.ERROR }
            .forEach { problems += "${it.source?.name ?: "?"}:${it.lineNumber}: ${it.getMessage(null)}" }
        return ScanResult(found, problems)
    }

    private class Visitor(
        val path: String,
        val sourceSet: String,
        val found: MutableSet<Found>,
        val problems: MutableList<String>,
    ) : TreePathScanner<Void?, Void?>() {
        private val classNames = ArrayDeque<String>()
        private var memberName: String? = null
        private var inMemberClass = true

        private fun key() = classNames.joinToString(".") + (memberName?.let { "#$it" } ?: "")

        override fun visitCompilationUnit(node: CompilationUnitTree, p: Void?): Void? {
            node.packageAnnotations.forEach { check(it) }
            node.module?.annotations?.forEach { check(it) }
            return super.visitCompilationUnit(node, p)
        }

        override fun visitClass(node: ClassTree, p: Void?): Void? {
            val parent = currentPath.parentPath.leaf
            val memberLevel = parent is CompilationUnitTree || (parent is ClassTree && inMemberClass)
            val savedMember = memberName
            val savedInMember = inMemberClass
            if (memberLevel) {
                classNames.addLast(node.simpleName.toString())
                memberName = null
            }
            inMemberClass = memberLevel
            check(node.modifiers)
            try {
                return super.visitClass(node, p)
            } finally {
                if (memberLevel) classNames.removeLast()
                memberName = savedMember
                inMemberClass = savedInMember
            }
        }

        override fun visitMethod(node: MethodTree, p: Void?): Void? {
            val saved = memberName
            if (inMemberClass) memberName = signature(node)
            check(node.modifiers)
            try {
                return super.visitMethod(node, p)
            } finally {
                memberName = saved
            }
        }

        override fun visitVariable(node: VariableTree, p: Void?): Void? {
            val field = inMemberClass && currentPath.parentPath.leaf is ClassTree
            val saved = memberName
            if (field) memberName = node.name.toString()
            check(node.modifiers)
            try {
                return super.visitVariable(node, p)
            } finally {
                memberName = saved
            }
        }

        private fun signature(node: MethodTree): String =
            node.name.toString() + node.parameters.joinToString(",", "(", ")") {
                TYPE_ANNOTATION.replace(it.type.toString(), "").replace(" ", "")
            }

        private fun check(modifiers: ModifiersTree) = modifiers.annotations.forEach { check(it) }

        private fun check(annotation: AnnotationTree) {
            val type = annotation.annotationType
            val simple = when (type) {
                is IdentifierTree -> type.name.toString()
                is MemberSelectTree -> type.identifier.toString()
                else -> return
            }
            if (simple != "SuppressWarnings") return
            val argument = annotation.arguments.singleOrNull()
            val value = (argument as? AssignmentTree)?.expression ?: argument
            val values = when (value) {
                is NewArrayTree -> value.initializers.orEmpty()
                null -> emptyList()
                else -> listOf(value)
            }
            for (item in values) {
                val literal = (item as? LiteralTree)?.value as? String
                if (literal == null) {
                    problems += "$path ${key()}: @SuppressWarnings value must be a string literal"
                } else {
                    found += Found(path, sourceSet, key(), literal)
                }
            }
        }
    }
}
