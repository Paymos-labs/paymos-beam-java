package io.paymos.beam;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.beam.sdk.coders.AtomicCoder;
import org.apache.beam.sdk.coders.CoderException;

/**
 * Deterministic, bounded Apache Beam {@link AtomicCoder} for {@link RawWebhookEnvelope}, avoiding
 * Java serialization, Kryo overhead, and VarInt length-prefix OOM bombs on distributed Beam runners.
 */
public final class RawWebhookEnvelopeCoder extends AtomicCoder<RawWebhookEnvelope> {

    private static final long serialVersionUID = 1L;
    private static final RawWebhookEnvelopeCoder INSTANCE = new RawWebhookEnvelopeCoder();

    /** Creates a {@link RawWebhookEnvelopeCoder} instance. */
    public RawWebhookEnvelopeCoder() {
    }

    /**
     * Returns the shared singleton {@link RawWebhookEnvelopeCoder}.
     *
     * @return singleton coder instance
     */
    public static RawWebhookEnvelopeCoder of() {
        return INSTANCE;
    }

    @Override
    public void encode(RawWebhookEnvelope value, OutputStream outStream) throws IOException {
        if (value == null) {
            throw new CoderException("Cannot encode a null RawWebhookEnvelope.");
        }
        Map<String, String> headers = value.headers();
        if (headers.size() > RawWebhookEnvelope.MAX_HEADERS) {
            throw new CoderException(
                    "Encoded header count " + headers.size()
                            + " exceeds maximum allowed " + RawWebhookEnvelope.MAX_HEADERS + ".");
        }
        BoundedCoderSupport.writeBytes(
                value.rawBodyUnsafe(), outStream, BoundedCoderSupport.MAX_ENVELOPE_BODY_BYTES);
        BoundedCoderSupport.writeNullableString(
                value.signatureHeader(), outStream, BoundedCoderSupport.MAX_RAW_HEADER_BYTES);
        BoundedCoderSupport.writeVarLong(value.receivedAtEpochSeconds(), outStream);
        BoundedCoderSupport.writeNullableString(
                value.sourceId(), outStream, BoundedCoderSupport.MAX_RAW_HEADER_BYTES);

        List<Map.Entry<String, String>> sortedEntries = new ArrayList<>(headers.entrySet());
        sortedEntries.sort(Comparator.comparing(Map.Entry::getKey));
        BoundedCoderSupport.writeVarInt(sortedEntries.size(), outStream);
        for (Map.Entry<String, String> entry : sortedEntries) {
            BoundedCoderSupport.writeString(entry.getKey(), outStream, BoundedCoderSupport.MAX_RAW_HEADER_BYTES);
            BoundedCoderSupport.writeNullableString(
                    entry.getValue(), outStream, BoundedCoderSupport.MAX_RAW_HEADER_BYTES);
        }
    }

    @Override
    public RawWebhookEnvelope decode(InputStream inStream) throws IOException {
        byte[] bodyBytes = BoundedCoderSupport.readBoundedBytes(
                inStream, BoundedCoderSupport.MAX_ENVELOPE_BODY_BYTES);
        String signatureHeader = BoundedCoderSupport.readBoundedNullableString(
                inStream, BoundedCoderSupport.MAX_RAW_HEADER_BYTES);
        long receivedAt = BoundedCoderSupport.readVarLong(inStream);
        String sourceId = BoundedCoderSupport.readBoundedNullableString(
                inStream, BoundedCoderSupport.MAX_RAW_HEADER_BYTES);
        int headerCount = BoundedCoderSupport.readVarInt(inStream);
        if (headerCount < 0 || headerCount > RawWebhookEnvelope.MAX_HEADERS) {
            throw new CoderException("Invalid encoded header count: " + headerCount);
        }
        Map<String, String> headers = null;
        if (headerCount > 0) {
            headers = new LinkedHashMap<>(headerCount);
            for (int i = 0; i < headerCount; i++) {
                String key = BoundedCoderSupport.readBoundedString(
                        inStream, BoundedCoderSupport.MAX_RAW_HEADER_BYTES);
                if (headers.containsKey(key)) {
                    throw new CoderException("Duplicate encoded header key.");
                }
                String val = BoundedCoderSupport.readBoundedNullableString(
                        inStream, BoundedCoderSupport.MAX_RAW_HEADER_BYTES);
                headers.put(key, val);
            }
        }
        try {
            return new RawWebhookEnvelope(bodyBytes, signatureHeader, receivedAt, sourceId, headers);
        } catch (IllegalArgumentException ex) {
            throw new CoderException("Invalid decoded RawWebhookEnvelope.", ex);
        }
    }
}
