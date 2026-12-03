package io.github.ppzxc.gradle.policy

import java.io.File
import org.jetbrains.kotlin.CoreEnvironmentDeprecation
import org.jetbrains.kotlin.cli.extensionsStorage
import org.jetbrains.kotlin.cli.jvm.compiler.EnvironmentConfigFiles
import org.jetbrains.kotlin.cli.jvm.compiler.KotlinCoreEnvironment
import org.jetbrains.kotlin.com.intellij.openapi.util.Disposer
import org.jetbrains.kotlin.com.intellij.psi.util.PsiTreeUtil
import org.jetbrains.kotlin.compiler.plugin.CompilerPluginRegistrar
import org.jetbrains.kotlin.compiler.plugin.ExperimentalCompilerApi
import org.jetbrains.kotlin.config.CompilerConfiguration
import org.jetbrains.kotlin.psi.KtAnnotatedExpression
import org.jetbrains.kotlin.psi.KtAnnotationEntry
import org.jetbrains.kotlin.psi.KtClassOrObject
import org.jetbrains.kotlin.psi.KtLiteralStringTemplateEntry
import org.jetbrains.kotlin.psi.KtNamedDeclaration
import org.jetbrains.kotlin.psi.KtNamedFunction
import org.jetbrains.kotlin.psi.KtProperty
import org.jetbrains.kotlin.psi.KtPsiFactory
import org.jetbrains.kotlin.psi.KtStringTemplateExpression

object KotlinSuppressionScanner {
    @OptIn(CoreEnvironmentDeprecation::class, CompilerConfiguration.Internals::class, ExperimentalCompilerApi::class)
    fun scan(files: Map<String, File>): ScanResult {
        val found = mutableSetOf<Found>()
        val problems = mutableListOf<String>()
        val disposable = Disposer.newDisposable()
        try {
            val configuration = CompilerConfiguration().apply {
                extensionsStorage = CompilerPluginRegistrar.ExtensionStorage()
            }
            val environment = KotlinCoreEnvironment.createForProduction(disposable, configuration, EnvironmentConfigFiles.JVM_CONFIG_FILES)
            val factory = KtPsiFactory(environment.project)
            for ((path, file) in files) {
                val source = factory.createFile(file.name, file.readText())
                val aliases = source.importDirectives.filter { it.importedFqName?.asString() == "kotlin.Suppress" }
                    .mapNotNull { it.aliasName }.toSet()
                for (annotation in PsiTreeUtil.findChildrenOfType(source, KtAnnotationEntry::class.java)) {
                    val type = annotation.typeReference?.text
                    if (type != "Suppress" && type != "kotlin.Suppress" && type !in aliases) continue
                    val member = memberKey(annotation)
                    for (argument in annotation.valueArguments) {
                        val value = argument.getArgumentExpression() as? KtStringTemplateExpression
                        if (value == null || value.entries.any { it !is KtLiteralStringTemplateEntry }) {
                            problems += "$path $member: Kotlin @Suppress value must be a string literal"
                        } else {
                            found += Found(path, "build-logic", member, value.entries.joinToString("") { it.text })
                        }
                    }
                }
            }
        } finally {
            Disposer.dispose(disposable)
        }
        return ScanResult(found, problems)
    }

    private fun memberKey(annotation: KtAnnotationEntry): String {
        val parents = generateSequence(annotation.parent) { it.parent }.toList()
        val classes = parents.filterIsInstance<KtClassOrObject>().asReversed().mapNotNull { it.name }.joinToString(".")
        val declaration = parents.filterIsInstance<KtNamedDeclaration>()
            .firstOrNull { it.nameIdentifier != null && (it !is KtProperty || !it.isLocal) }
        val name = when (declaration) {
            is KtClassOrObject, null -> ""
            is KtNamedFunction -> declaration.name + declaration.valueParameters.joinToString(",", "(", ")") {
                it.typeReference?.text.orEmpty()
            }
            else -> declaration.name.orEmpty()
        }
        val expression = parents.takeWhile { it != declaration }.filterIsInstance<KtAnnotatedExpression>()
            .firstOrNull()?.baseExpression?.text
        val member = listOf(classes, name).filter { it.isNotEmpty() }.joinToString("#").ifEmpty { "<file>" }
        return if (expression == null) member else "$member@$expression"
    }
}
