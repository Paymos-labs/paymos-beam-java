package io.paymos.beam;

import java.io.Serializable;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Objects;
import java.util.regex.Pattern;
import org.apache.beam.sdk.coders.DefaultCoder;

/**
 * Immutable Apache Beam dead-letter record emitted on {@link VerifyPaymosWebhooks#DEAD_LETTERS}
 * whenever a raw Paymos webhook fails cryptographic signature verification, replay tolerance checks,
 * strict RFC 8259 JSON parsing, Paymos domain invariants, or expected environment isolation.
 *
 * <p>Security invariants:
 * <ul>
 *   <li>NEVER stores raw unredacted body bytes, raw signature headers, or configured secrets.</li>
 *   <li>{@link #redactedDetail()}, {@link #sourceId()}, and {@link #problemDetailsJson()} are
 *       unconditionally scrubbed with {@link PaymosRedactor} and bounded in length.</li>
 *   <li>{@link #bodySha256Hex()} is strictly validated as a 64-character lowercase hexadecimal
 *       SHA-256 digest of the raw body bytes.</li>
 * </ul>
 */
@DefaultCoder(PaymosDeadLetterCoder.class)
public final class PaymosDeadLetter implements Serializable {

    private static final long serialVersionUID = 1L;

    /** Maximum permitted character length for {@link #problemDetailsJson()}. */
    public static final int MAX_PROBLEM_JSON_CHARS = 8192;

    private static final HexFormat LOWER_HEX = HexFormat.of();
    private static final Pattern LOWER_SHA256_HEX = Pattern.compile("\\A[0-9a-f]{64}\\z");

    /** Canonical machine-readable rejection reason code. */
    private final String reasonCode;
    /** Canonical RFC 9457 HTTP status code ({@code 400..599}). */
    private final int httpStatus;
    /** Redacted diagnostic detail message. */
    private final String redactedDetail;
    /** Redacted optional ingestion source identifier. */
    private final String sourceId;
    /** Reception Unix epoch timestamp in seconds. */
    private final long receivedAtEpochSeconds;
    /** Lowercase 64-character SHA-256 hex digest of raw body bytes. */
    private final String bodySha256Hex;
    /** Serialized RFC 9457 Problem Details JSON envelope. */
    private final String problemDetailsJson;

    /**
     * Constructs an immutable scrubbed dead-letter record with strict fail-closed validation.
     *
     * @param reasonCode canonical machine-readable rejection reason code
     * @param httpStatus RFC 9457 HTTP status code ({@code 400..599})
     * @param redactedDetail redacted safe human-readable detail
     * @param sourceId redacted optional ingestion source identifier, or {@code null}
     * @param receivedAtEpochSeconds Unix epoch seconds when the rejected delivery was received
     * @param bodySha256Hex lowercase 64-character SHA-256 hex digest of raw body bytes
     * @param problemDetailsJson RFC 9457 Problem Details JSON serialization (scrubbed and bounded)
     */
    public PaymosDeadLetter(
            String reasonCode,
            int httpStatus,
            String redactedDetail,
            String sourceId,
            long receivedAtEpochSeconds,
            String bodySha256Hex,
            String problemDetailsJson
    ) {
        if (httpStatus < 400 || httpStatus > 599) {
            throw new IllegalArgumentException("Dead-letter httpStatus must be in 400..599.");
        }
        Objects.requireNonNull(bodySha256Hex, "bodySha256Hex");
        if (!LOWER_SHA256_HEX.matcher(bodySha256Hex).matches()) {
            throw new IllegalArgumentException(
                    "bodySha256Hex must be a 64-character lowercase hexadecimal SHA-256 digest.");
        }
        Objects.requireNonNull(problemDetailsJson, "problemDetailsJson");
        String safeCode = PaymosRedactor.redactAndTruncate(
                Objects.requireNonNull(reasonCode, "reasonCode"), 128);
        this.reasonCode = safeCode.isBlank() ? "invalid_webhook" : safeCode;
        this.httpStatus = httpStatus;
        this.redactedDetail = PaymosRedactor.redactAndTruncate(
                Objects.requireNonNull(redactedDetail, "redactedDetail"),
                PaymosProblemDetails.MAX_TEXT_LENGTH
        );
        this.sourceId = sourceId == null ? null : PaymosRedactor.redactAndTruncate(sourceId, 128);
        this.receivedAtEpochSeconds = receivedAtEpochSeconds;
        this.bodySha256Hex = bodySha256Hex;
        this.problemDetailsJson = sanitizeProblemDetailsJson(
                httpStatus, this.reasonCode, this.redactedDetail, problemDetailsJson);
    }

    private static String sanitizeProblemDetailsJson(
            int httpStatus,
            String safeReasonCode,
            String safeDetail,
            String candidateJson
    ) {
        if (isCleanBoundedProblemJson(candidateJson, httpStatus)) {
            return candidateJson;
        }
        String boundedInput = candidateJson.length() <= MAX_PROBLEM_JSON_CHARS ? candidateJson : null;
        String rebuilt = PaymosProblemDetails.parseOrFallback(httpStatus, boundedInput).toJson();
        if (isCleanBoundedProblemJson(rebuilt, httpStatus)) {
            return rebuilt;
        }
        return PaymosProblemDetails.localError(
                httpStatus,
                safeReasonCode,
                PaymosProblemDetails.defaultTitleForStatus(httpStatus),
                safeDetail
        ).toJson();
    }

    private static boolean isCleanBoundedProblemJson(String json, int httpStatus) {
        return json != null
                && !json.isEmpty()
                && json.length() <= MAX_PROBLEM_JSON_CHARS
                && !PaymosRedactor.containsControlChar(json)
                && !PaymosRedactor.containsUnpairedSurrogate(json)
                && PaymosRedactor.redactSecrets(json).equals(json)
                && PaymosProblemDetails.parseStrict(json, httpStatus).isPresent();
    }

    /**
     * Builds a scrubbed {@link PaymosDeadLetter} with an RFC 9457 {@link PaymosProblemDetails} JSON envelope.
     *
     * @param reasonCode machine-readable rejection reason code
     * @param httpStatus RFC 9457 HTTP status code ({@code 400..599})
     * @param title RFC 9457 short error title
     * @param rawDetail detail message to redact before storage
     * @param sourceId optional ingestion source identifier (redacted)
     * @param receivedAtEpochSeconds reception Unix timestamp
     * @param rawBody raw body bytes (hashed via SHA-256 only; never stored)
     * @param activeSecrets configured active secrets to scrub if accidentally echoed
     * @return scrubbed {@link PaymosDeadLetter}
     */
    public static PaymosDeadLetter create(
            String reasonCode,
            int httpStatus,
            String title,
            String rawDetail,
            String sourceId,
            long receivedAtEpochSeconds,
            byte[] rawBody,
            String... activeSecrets
    ) {
        String safeCode = PaymosRedactor.redactAndTruncate(
                reasonCode == null ? "invalid_webhook" : reasonCode, 128, activeSecrets);
        String safeDetail = PaymosRedactor.redactAndTruncate(
                rawDetail == null ? "Webhook rejected." : rawDetail,
                PaymosProblemDetails.MAX_TEXT_LENGTH,
                activeSecrets
        );
        String safeSourceId = sourceId == null
                ? null
                : PaymosRedactor.redactAndTruncate(sourceId, 128, activeSecrets);
        PaymosProblemDetails problem = PaymosProblemDetails.localError(
                httpStatus,
                safeCode,
                title,
                safeDetail,
                activeSecrets
        );
        return new PaymosDeadLetter(
                safeCode,
                httpStatus,
                problem.detail(),
                safeSourceId,
                receivedAtEpochSeconds,
                sha256Hex(rawBody),
                problem.toJson()
        );
    }

    /**
     * Computes lowercase 64-character SHA-256 hex of raw bytes (empty array hashed for {@code null}).
     *
     * @param bytes raw bytes
     * @return 64-character lowercase SHA-256 hex digest
     */
    public static String sha256Hex(byte[] bytes) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] digest = md.digest(bytes == null ? new byte[0] : bytes);
            return LOWER_HEX.formatHex(digest);
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException("SHA-256 is unavailable in the JRE.", ex);
        }
    }

    /**
     * Returns the machine-readable rejection reason code.
     *
     * @return reason code
     */
    public String reasonCode() {
        return reasonCode;
    }

    /**
     * Returns the canonical RFC 9457 HTTP status code ({@code 400..599}).
     *
     * @return HTTP status code
     */
    public int httpStatus() {
        return httpStatus;
    }

    /**
     * Returns the redacted diagnostic detail message.
     *
     * @return redacted detail string
     */
    public String redactedDetail() {
        return redactedDetail;
    }

    /**
     * Returns the redacted optional ingestion source identifier, or {@code null}.
     *
     * @return redacted source ID or {@code null}
     */
    public String sourceId() {
        return sourceId;
    }

    /**
     * Returns the reception Unix epoch timestamp in seconds.
     *
     * @return reception timestamp
     */
    public long receivedAtEpochSeconds() {
        return receivedAtEpochSeconds;
    }

    /**
     * Returns the 64-character lowercase SHA-256 hex digest of the raw body bytes.
     *
     * @return SHA-256 hex digest
     */
    public String bodySha256Hex() {
        return bodySha256Hex;
    }

    /**
     * Returns the serialized RFC 9457 Problem Details JSON document.
     *
     * @return RFC 9457 Problem Details JSON string
     */
    public String problemDetailsJson() {
        return problemDetailsJson;
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (!(obj instanceof PaymosDeadLetter other)) {
            return false;
        }
        return httpStatus == other.httpStatus
                && receivedAtEpochSeconds == other.receivedAtEpochSeconds
                && Objects.equals(reasonCode, other.reasonCode)
                && Objects.equals(redactedDetail, other.redactedDetail)
                && Objects.equals(sourceId, other.sourceId)
                && Objects.equals(bodySha256Hex, other.bodySha256Hex)
                && Objects.equals(problemDetailsJson, other.problemDetailsJson);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
                reasonCode,
                httpStatus,
                redactedDetail,
                sourceId,
                receivedAtEpochSeconds,
                bodySha256Hex,
                problemDetailsJson
        );
    }

    @Override
    public String toString() {
        return "PaymosDeadLetter[reasonCode=" + reasonCode
                + ", httpStatus=" + httpStatus
                + ", sourceId=" + sourceId
                + ", receivedAtEpochSeconds=" + receivedAtEpochSeconds
                + ", bodySha256Hex=" + bodySha256Hex
                + ", redactedDetail=" + redactedDetail
                + "]";
    }
}
