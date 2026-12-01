package io.github.ppzxc.smq.pmd;

import java.util.Locale;
import net.sourceforge.pmd.lang.java.ast.ASTCompilationUnit;
import net.sourceforge.pmd.lang.java.ast.ASTPackageDeclaration;
import net.sourceforge.pmd.lang.java.ast.JavaComment;
import net.sourceforge.pmd.lang.java.ast.JavadocComment;
import net.sourceforge.pmd.lang.java.rule.AbstractJavaRule;

public class CommentPolicyRule extends AbstractJavaRule {
    public static final net.sourceforge.pmd.properties.PropertyDescriptor<Boolean> SPOTLESS_TOGGLES =
        net.sourceforge.pmd.properties.PropertyFactory.booleanProperty("spotlessToggles").desc("Spotless toggleOffOn is configured").defaultValue(false).build();
    public CommentPolicyRule() { definePropertyDescriptor(SPOTLESS_TOGGLES); }

    @Override public Object visit(ASTCompilationUnit unit, Object data) {
        String path = unit.getTextDocument().getFileId().getAbsolutePath().replace('\\', '/');
        int firstDeclaration = unit.getFirstChild() == null ? Integer.MAX_VALUE
                : unit.getFirstChild().getTextRegion().getStartOffset();
        boolean licenseSeen = false;
        java.util.Set<JavaComment> paired = new java.util.HashSet<>();
        JavaComment off = null;
        if (getProperty(SPOTLESS_TOGGLES)) {
            for (JavaComment comment : unit.getComments()) {
                String text = comment.getText().toString().trim();
                if (text.equals("// spotless:off")) off = off == null ? comment : null;
                else if (text.equals("// spotless:on") && off != null) {
                    paired.add(off); paired.add(comment); off = null;
                }
            }
        }
        for (JavaComment comment : unit.getComments()) {
            if (paired.contains(comment)) continue;
            String text = comment.getText().toString();
            String lower = text.toLowerCase(Locale.ROOT);
            boolean license = !comment.isSingleLine() && !licenseSeen
                    && comment.getToken().getRegion().getStartOffset() < firstDeclaration
                    && !lower.contains("todo") && !lower.contains("fixme")
                    && lower.matches("(?s)/\\*+\\s*(?:\\*\\s*)?(?:copyright\\b|spdx-license-identifier:|all rights reserved\\b|licensed under\\b).*");
            if (license) { licenseSeen = true; continue; }
            if (!lower.contains("todo") && !lower.contains("fixme") && comment instanceof JavadocComment doc
                    && doc.getOwner() instanceof ASTPackageDeclaration && (path.endsWith("/package-info.java") || path.equals("package-info.java"))) continue;
            asCtx(data).addViolationNoSuppress(comment, unit.getAstInfo(), "STYLE-011: implementation comment is forbidden");
        }
        return data;
    }

}
