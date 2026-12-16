package io.github.ppzxc.smq.storage.sqlite;

import io.github.ppzxc.smq.SmqStorageException;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;

final class MessageHeaders {

    private MessageHeaders() {}

    static byte[] encode(final Map<String, String> headers) {
        try {
            final ByteArrayOutputStream bytes;
            final DataOutputStream out;
            bytes = new ByteArrayOutputStream();
            out = new DataOutputStream(bytes);
            out.writeInt(headers.size());
            for (final Map.Entry<String, String> e : headers.entrySet()) {
                writeString(out, e.getKey());
                writeString(out, e.getValue());
            }
            return bytes.toByteArray();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    static Map<String, String> decode(final byte[] raw) {
        try {
            return decodeChecked(raw);
        } catch (IOException e) {
            throw new SmqStorageException("invalid message headers", e);
        }
    }

    private static Map<String, String> decodeChecked(final byte[] raw) throws IOException {
        final DataInputStream in;
        final int n;
        final Map<String, String> headers;
        in = new DataInputStream(new ByteArrayInputStream(raw));
        n = in.readInt();
        if (n < 0 || n > in.available() / 8) {
            throw new IOException("invalid header count");
        }
        headers = new LinkedHashMap<>();
        for (int i = 0; i < n; i++) {
            headers.put(readString(in), readString(in));
        }
        return headers;
    }

    private static void writeString(final DataOutputStream out, final String s) throws IOException {
        final byte[] b;
        b = s.getBytes(StandardCharsets.UTF_8);
        out.writeInt(b.length);
        out.write(b);
    }

    private static String readString(final DataInputStream in) throws IOException {
        final int length;
        final byte[] b;
        length = in.readInt();
        if (length < 0 || length > in.available()) {
            throw new IOException("invalid header string length");
        }
        b = new byte[length];
        in.readFully(b);
        return new String(b, StandardCharsets.UTF_8);
    }
}
