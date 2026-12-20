package io.paymos.beam;

import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import org.apache.beam.sdk.coders.DefaultCoder;

/**
 * Immutable Apache Beam input record representing a raw, unverified Paymos webhook HTTP delivery
 * ingested from Kafka, Pub/Sub, Kinesis, HTTP listeners, or replay storage.
 *
 * <p>Security invariants:
 * <ul>
 *   <li>Raw body bytes are defensively copied on construction and public retrieval.</li>
 *   <li>HTTP header maps are bounded to at most {@value #MAX_HEADERS} entries.</li>
 *   <li>{@link #toString()} NEVER emits raw body bytes, signature header values, or HTTP header values.</li>
 *   <li>Callers may provide either {@link #signatureHeader()} directly, a full HTTP {@link #headers()}
 *       map (enabling strict forbidden header-alias detection inside {@link VerifyPaymosWebhooks}), or both.</li>
 * </ul>
 */
@DefaultCoder(RawWebhookEnvelopeCoder.class)
public final class RawWebhookEnvelope implements Serializable {

    private static final long serialVersionUID = 1L;

    /** Maximum permitted number of HTTP header entries per envelope. */
    public static final int MAX_HEADERS = 256;

    /** Defensively copied raw UTF-8 HTTP request body bytes. */
    private final byte[] bodyBytes;
    /** Raw {@code X-Webhook-Signature} header value, or {@code null}. */
    private final String signatureHeader;
    /** Reception Unix epoch timestamp in seconds. */
    private final long receivedAtEpochSeconds;
    /** Optional ingestion source identifier. */
    private final String sourceId;
    /** Defensively copied single-value HTTP header map. */
    private final LinkedHashMap<String, String> headers;

    /**
     * Constructs an immutable raw webhook delivery envelope.
     *
     * @param bodyBytes exact raw UTF-8 HTTP request body bytes ({@code null} treated as empty byte array)
     * @param signatureHeader raw {@code X-Webhook-Signature} header value (nullable when {@code headers} is supplied)
     * @param receivedAtEpochSeconds Unix epoch seconds when the delivery was received (used for replay protection)
     * @param sourceId optional ingestion source identifier for correlation (nullable)
     * @param headers optional single-value HTTP header map (at most {@value #MAX_HEADERS} entries, nullable)
     */
    public RawWebhookEnvelope(
            byte[] bodyBytes,
            String signatureHeader,
            long receivedAtEpochSeconds,
            String sourceId,
            Map<String, String> headers
    ) {
        this.bodyBytes = bodyBytes == null ? new byte[0] : Arrays.copyOf(bodyBytes, bodyBytes.length);
        this.signatureHeader = signatureHeader;
        this.receivedAtEpochSeconds = receivedAtEpochSeconds;
        this.sourceId = sourceId;
        if (headers == null || headers.isEmpty()) {
            this.headers = new LinkedHashMap<>(0);
        } else {
            if (headers.size() > MAX_HEADERS) {
                throw new IllegalArgumentException(
                        "Webhook envelope headers cannot exceed " + MAX_HEADERS + " entries.");
            }
            LinkedHashMap<String, String> copy = new LinkedHashMap<>(headers.size());
            for (Map.Entry<String, String> entry : headers.entrySet()) {
                if (entry.getKey() != null) {
                    copy.put(entry.getKey(), entry.getValue());
                }
            }
            this.headers = copy;
        }
    }

    /**
     * Creates a raw webhook envelope from raw UTF-8 bytes and an {@code X-Webhook-Signature} header.
     *
     * @param bodyBytes exact raw UTF-8 HTTP request body bytes
     * @param signatureHeader raw {@code X-Webhook-Signature} header value
     * @param receivedAtEpochSeconds Unix epoch seconds when received
     * @return immutable {@link RawWebhookEnvelope}
     */
    public static RawWebhookEnvelope of(
            byte[] bodyBytes,
            String signatureHeader,
            long receivedAtEpochSeconds
    ) {
        return new RawWebhookEnvelope(bodyBytes, signatureHeader, receivedAtEpochSeconds, null, null);
    }

    /**
     * Creates a raw webhook envelope from raw UTF-8 bytes, signature header, timestamp, and source ID.
     *
     * @param bodyBytes exact raw UTF-8 HTTP request body bytes
     * @param signatureHeader raw {@code X-Webhook-Signature} header value
     * @param receivedAtEpochSeconds Unix epoch seconds when received
     * @param sourceId optional ingestion source identifier
     * @return immutable {@link RawWebhookEnvelope}
     */
    public static RawWebhookEnvelope of(
            byte[] bodyBytes,
            String signatureHeader,
            long receivedAtEpochSeconds,
            String sourceId
    ) {
        return new RawWebhookEnvelope(bodyBytes, signatureHeader, receivedAtEpochSeconds, sourceId, null);
    }

    /**
     * Creates a raw webhook envelope from a UTF-8 JSON string and signature header.
     *
     * @param rawUtf8Body exact raw UTF-8 JSON body string
     * @param signatureHeader raw {@code X-Webhook-Signature} header value
     * @param receivedAtEpochSeconds Unix epoch seconds when received
     * @param sourceId optional ingestion source identifier
     * @return immutable {@link RawWebhookEnvelope}
     */
    public static RawWebhookEnvelope ofUtf8(
            String rawUtf8Body,
            String signatureHeader,
            long receivedAtEpochSeconds,
            String sourceId
    ) {
        byte[] bytes = rawUtf8Body == null ? new byte[0] : rawUtf8Body.getBytes(StandardCharsets.UTF_8);
        return new RawWebhookEnvelope(bytes, signatureHeader, receivedAtEpochSeconds, sourceId, null);
    }

    /**
     * Creates a raw webhook envelope carrying a full HTTP header map for strict header-alias enforcement.
     *
     * @param bodyBytes exact raw UTF-8 HTTP request body bytes
     * @param headers single-value HTTP header map
     * @param receivedAtEpochSeconds Unix epoch seconds when received
     * @param sourceId optional ingestion source identifier
     * @return immutable {@link RawWebhookEnvelope}
     */
    public static RawWebhookEnvelope withHeaders(
            byte[] bodyBytes,
            Map<String, String> headers,
            long receivedAtEpochSeconds,
            String sourceId
    ) {
        return new RawWebhookEnvelope(bodyBytes, null, receivedAtEpochSeconds, sourceId, headers);
    }

    /**
     * Returns a defensive copy of the exact raw HTTP request body bytes.
     *
     * @return defensive copy of raw body bytes
     */
    public byte[] bodyBytes() {
        return Arrays.copyOf(bodyBytes, bodyBytes.length);
    }

    /**
     * Package-private read-only view of the backing raw body bytes for internal encoders and verifiers.
     * Callers MUST NEVER mutate the returned array.
     */
    byte[] rawBodyUnsafe() {
        return bodyBytes;
    }

    /**
     * Returns the exact length in bytes of the raw request body without copying.
     *
     * @return raw body length in bytes
     */
    public int bodyLength() {
        return bodyBytes.length;
    }

    /**
     * Returns the raw {@code X-Webhook-Signature} header value, or {@code null} when only {@link #headers()} is set.
     *
     * @return signature header value or {@code null}
     */
    public String signatureHeader() {
        return signatureHeader;
    }

    /**
     * Returns the Unix epoch timestamp in seconds when the webhook delivery was received.
     *
     * @return reception timestamp in Unix seconds
     */
    public long receivedAtEpochSeconds() {
        return receivedAtEpochSeconds;
    }

    /**
     * Returns the optional ingestion source identifier, or {@code null}.
     *
     * @return source identifier or {@code null}
     */
    public String sourceId() {
        return sourceId;
    }

    /**
     * Returns the unmodifiable single-value HTTP header map (empty when none was supplied).
     *
     * @return unmodifiable HTTP headers map
     */
    public Map<String, String> headers() {
        return Collections.unmodifiableMap(headers);
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (!(obj instanceof RawWebhookEnvelope other)) {
            return false;
        }
        return receivedAtEpochSeconds == other.receivedAtEpochSeconds
                && Arrays.equals(bodyBytes, other.bodyBytes)
                && Objects.equals(signatureHeader, other.signatureHeader)
                && Objects.equals(sourceId, other.sourceId)
                && Objects.equals(headers, other.headers);
    }

    @Override
    public int hashCode() {
        int result = Objects.hash(signatureHeader, receivedAtEpochSeconds, sourceId, headers);
        result = 31 * result + Arrays.hashCode(bodyBytes);
        return result;
    }

    @Override
    public String toString() {
        return "RawWebhookEnvelope[sourceId=" + (sourceId == null ? "null" : PaymosRedactor.redactAndTruncate(sourceId, 64))
                + ", receivedAtEpochSeconds=" + receivedAtEpochSeconds
                + ", bodyBytes=<" + bodyBytes.length + " bytes>"
                + ", hasSignatureHeader=" + (signatureHeader != null && !signatureHeader.isEmpty())
                + ", headerCount=" + headers.size()
                + "]";
    }
}
