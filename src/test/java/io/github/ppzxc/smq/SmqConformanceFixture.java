package io.github.ppzxc.smq;

import io.github.ppzxc.smq.storage.StorageFactory;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;

abstract class SmqConformanceFixture {

    static final Instant T0 = Instant.parse("2026-01-01T00:00:00Z");

    @TempDir
    Path dir;

    final MutableClock clock = new MutableClock(T0);

    final List<Smq> opened = new ArrayList<>();

    abstract StorageFactory factory();

    Smq openWith(final BuilderSettings settings) {
        return settings.open(this.factory().open(this.dir));
    }

    private Smq register(final BuilderSettings settings) {
        final Smq smq;
        smq = this.openWith(settings);
        this.opened.add(smq);
        return smq;
    }

    Smq open(final Duration lease) {
        final BuilderSettings settings;
        settings = new BuilderSettings();
        settings.clock(this.clock);
        settings.leaseDuration(lease);
        return this.register(settings);
    }

    Smq open() {
        final BuilderSettings settings;
        settings = new BuilderSettings();
        settings.clock(this.clock);
        return this.register(settings);
    }

    static OutgoingMessage msg(final String s) {
        return OutgoingMessage.of(s.getBytes(StandardCharsets.UTF_8));
    }

    static String text(final Message m) {
        return new String(m.payload(), StandardCharsets.UTF_8);
    }

    @AfterEach
    void closeAll() {
        this.opened.forEach(Smq::close);
    }

    static OutgoingMessage msg(final String s) {
        return OutgoingMessage.of(s.getBytes(StandardCharsets.UTF_8));
    }

    static String text(final Message m) {
        return new String(m.payload(), StandardCharsets.UTF_8);
    }
}
