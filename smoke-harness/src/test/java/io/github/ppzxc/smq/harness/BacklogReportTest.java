package io.github.ppzxc.smq.harness;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.nio.file.Path;
import org.junit.jupiter.api.Test;

class BacklogReportTest {

    @Test
    void reportPathsInsideTheRunDirectoryArePortableRelativePaths() {
        final Path reportRoot = Path.of(System.getProperty("java.io.tmpdir"))
                .resolve("bench-root")
                .toAbsolutePath()
                .normalize();
        final Path reportPath = reportRoot.resolve("build/work");
        final String previousReportRoot = System.getProperty("smoke.reportRoot");
        System.setProperty("smoke.reportRoot", reportRoot.toString());
        try {
            assertEquals(reportRoot.relativize(reportPath).toString(), JsonReport.portablePath(reportPath.toString()));
        } finally {
            if (previousReportRoot == null) {
                System.clearProperty("smoke.reportRoot");
            } else {
                System.setProperty("smoke.reportRoot", previousReportRoot);
            }
        }
    }

    @Test
    void reportUsesTheMeasuredProductRevisionWhenTheHarnessRunsFromAnotherCheckout() {
        final String previousRevision = System.getProperty("smoke.revision");
        final String measuredRevision = "a".repeat(40);
        System.setProperty("smoke.revision", measuredRevision);
        try {
            assertEquals(measuredRevision, BacklogReport.revision());
        } finally {
            if (previousRevision == null) {
                System.clearProperty("smoke.revision");
            } else {
                System.setProperty("smoke.revision", previousRevision);
            }
        }
    }
}
