package io.paymos.beam;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import org.apache.beam.sdk.coders.CoderException;
import org.apache.beam.sdk.util.VarInt;

/**
 * Bounded binary encoding/decoding helpers shared by all Paymos Apache Beam {@code AtomicCoder}
 * implementations to prevent VarInt length-prefix OOM bombs, truncated-stream over-allocation,
 * malformed UTF-8, and uncaught validation exceptions.
 */
final class BoundedCoderSupport {

    /** Maximum raw envelope body bytes accepted on the wire (2 MiB so 1 MiB+ deliveries reach DLQ cleanly). */
    static final int MAX_ENVELOPE_BODY_BYTES = 2 * 1024 * 1024;

    /** Maximum verified JSON payload bytes (1 MiB matching PaymosCatalog hard ceiling). */
    static final int MAX_JSON_BYTES = PaymosCatalog.MAX_WEBHOOK_PAYLOAD_BYTES;

    /** Maximum header name or value UTF-8 bytes for verified records. */
    static final int MAX_HEADER_BYTES = PaymosCatalog.MAX_WEBHOOK_HEADER_BYTES;

    /** Maximum raw unverified header/sourceId UTF-8 bytes so oversized headers reach DLQ cleanly. */
    static final int MAX_RAW_HEADER_BYTES = 64 * 1024;

    /** Maximum RFC 9457 Problem Details JSON bytes. */
    static final int MAX_PROBLEM_JSON_BYTES = PaymosDeadLetter.MAX_PROBLEM_JSON_CHARS * 4;

    /** Maximum redacted detail text UTF-8 bytes. */
    static final int MAX_DETAIL_BYTES = PaymosProblemDetails.MAX_TEXT_LENGTH * 4;

    /** Maximum URL UTF-8 bytes. */
    static final int MAX_URL_BYTES = PaymosCheckoutUrl.MAX_URL_LENGTH;

    /** Maximum bounded identifier, event type, currency, network, or status UTF-8 bytes. */
    static final int MAX_TOKEN_BYTES = 512;

    /** Maximum canonical decimal string UTF-8 bytes. */
    static final int MAX_DECIMAL_BYTES = 128;

    private static final int READ_CHUNK_SIZE = 64 * 1024;

    private BoundedCoderSupport() {
    }

    static void writeBoolean(boolean value, OutputStream out) throws IOException {
        out.write(value ? 1 : 0);
    }

    static boolean readBoolean(InputStream in) throws IOException {
        int b = in.read();
        if (b == 0) {
            return false;
        }
        if (b == 1) {
            return true;
        }
        if (b < 0) {
            throw new CoderException("Unexpected EOF while decoding boolean.");
        }
        throw new CoderException("Invalid encoded boolean byte: " + b);
    }

    static void writeVarInt(int value, OutputStream out) throws IOException {
        VarInt.encode(value, out);
    }

    static int readVarInt(InputStream in) throws IOException {
        try {
            return VarInt.decodeInt(in);
        } catch (IOException ex) {
            throw new CoderException("Failed to decode VarInt length or integer.", ex);
        }
    }

    static void writeVarLong(long value, OutputStream out) throws IOException {
        VarInt.encode(value, out);
    }

    static long readVarLong(InputStream in) throws IOException {
        try {
            return VarInt.decodeLong(in);
        } catch (IOException ex) {
            throw new CoderException("Failed to decode VarLong value.", ex);
        }
    }

    static void writeNullableLong(Long value, OutputStream out) throws IOException {
        if (value == null) {
            out.write(0);
        } else {
            out.write(1);
            VarInt.encode(value.longValue(), out);
        }
    }

    static Long readNullableLong(InputStream in) throws IOException {
        if (!readBoolean(in)) {
            return null;
        }
        return Long.valueOf(readVarLong(in));
    }

    static void writeBytes(byte[] bytes, OutputStream out, int maxBytes) throws IOException {
        if (bytes == null) {
            throw new CoderException("Cannot encode null byte array.");
        }
        if (bytes.length > maxBytes) {
            throw new CoderException(
                    "Encoded byte array length " + bytes.length + " exceeds maximum allowed " + maxBytes + " bytes.");
        }
        VarInt.encode(bytes.length, out);
        out.write(bytes);
    }

    static byte[] readBoundedBytes(InputStream in, int maxBytes) throws IOException {
        int len = readVarInt(in);
        if (len < 0 || len > maxBytes) {
            throw new CoderException(
                    "Encoded length " + len + " is out of allowed range [0, " + maxBytes + "].");
        }
        if (len == 0) {
            return new byte[0];
        }
        if (len <= READ_CHUNK_SIZE) {
            byte[] buf = new byte[len];
            int offset = 0;
            while (offset < len) {
                int read = in.read(buf, offset, len - offset);
                if (read < 0) {
                    throw new CoderException(
                            "Unexpected EOF while reading " + len + " encoded bytes (got " + offset + ").");
                }
                offset += read;
            }
            return buf;
        }
        // Grow incrementally in bounded <= 64 KiB chunks so a truncated stream claiming maxBytes never pre-allocates maxBytes.
        ByteArrayOutputStream acc = new ByteArrayOutputStream(READ_CHUNK_SIZE);
        byte[] chunk = new byte[READ_CHUNK_SIZE];
        int remaining = len;
        while (remaining > 0) {
            int toRead = Math.min(chunk.length, remaining);
            int read = in.read(chunk, 0, toRead);
            if (read < 0) {
                throw new CoderException(
                        "Unexpected EOF while reading " + len + " encoded bytes (got " + acc.size() + ").");
            }
            acc.write(chunk, 0, read);
            remaining -= read;
        }
        return acc.toByteArray();
    }

    static void writeString(String value, OutputStream out, int maxBytes) throws IOException {
        if (value == null) {
            throw new CoderException("Cannot encode null string.");
        }
        if (PaymosRedactor.containsUnpairedSurrogate(value)) {
            throw new CoderException("Cannot encode string containing unpaired UTF-16 surrogates.");
        }
        byte[] utf8 = value.getBytes(StandardCharsets.UTF_8);
        writeBytes(utf8, out, maxBytes);
    }

    static String readBoundedString(InputStream in, int maxBytes) throws IOException {
        byte[] utf8 = readBoundedBytes(in, maxBytes);
        try {
            return StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(utf8))
                    .toString();
        } catch (CharacterCodingException ex) {
            throw new CoderException("Invalid UTF-8 sequence in encoded string.", ex);
        }
    }

    static void writeNullableString(String value, OutputStream out, int maxBytes) throws IOException {
        if (value == null) {
            out.write(0);
        } else {
            out.write(1);
            writeString(value, out, maxBytes);
        }
    }

    static String readBoundedNullableString(InputStream in, int maxBytes) throws IOException {
        if (!readBoolean(in)) {
            return null;
        }
        return readBoundedString(in, maxBytes);
    }
}
