package io.paymos.beam;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.options.ValueProvider;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.display.DisplayData;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.beam.sdk.values.TupleTagList;

/**
 * Apache Beam {@link PTransform} that verifies raw Paymos webhook deliveries in constant time,
 * enforces Paymos domain invariants, and splits the stream into:
 * <ul>
 *   <li>{@link #VERIFIED_EVENTS}: immutable {@link VerifiedPaymosEvent} records</li>
 *   <li>{@link #DEAD_LETTERS}: scrubbed {@link PaymosDeadLetter} records with RFC 9457 Problem Details</li>
 * </ul>
 *
 * <p>Security guarantees:
 * <ul>
 *   <li>Dual-secret rotation via {@code primarySecret} and optional {@code previousSecret},
 *       supplied as a {@link ValueProvider}{@code <String>}, a {@link PaymosSecretSupplier}, or
 *       a validated {@code whsec_*} string, resolved per bundle in {@code @StartBundle} and cleared
 *       in {@code @FinishBundle}. Runtime secret-provider failures route elements cleanly to
 *       {@link #DEAD_LETTERS} ({@code invalid_secret}, HTTP {@code 500}) without crashing the
 *       bundle or echoing exception text.</li>
 *   <li>{@link #populateDisplayData(DisplayData.Builder)} and {@link #toString()} strictly mask
 *       all secret values as {@code "****"} (or {@code "(not configured)"}).</li>
 *   <li>Evaluates {@code MessageDigest.isEqual} across every {@code (secret, v1)} pair without
 *       early exit, bounds replay tolerance to {@code 0..86400} seconds, caps raw body size at
 *       {@code <= 1 MiB}, rejects forbidden signature header aliases, parses strict RFC 8259 JSON,
 *       enforces all 18 canonical events, 9 wire invoice statuses, {@code invoice.paid_late}
 *       terminal preservation + {@code paid_late_at > 0}, {@code completed_at} preservation,
 *       signed {@code chain_id} values ({@code -239/-3/-2/-15/-21} and mainnet positive IDs),
 *       numeric {@code applied_fee_percent}, string-only financial amount fields, coupled
 *       {@code (currency, amount)} extraction, and Hosted Checkout URL binding to {@code invoice_id}.</li>
 * </ul>
 */
public final class VerifyPaymosWebhooks
        extends PTransform<PCollection<RawWebhookEnvelope>, PCollectionTuple> {

    private static final long serialVersionUID = 1L;

    /** Beam metrics namespace used for verification counters. */
    public static final String METRICS_NAMESPACE = "io.paymos.beam";

    /** Beam {@link Counter} name incremented for every verified Paymos webhook event. */
    public static final String METRIC_VERIFIED = "paymos.webhooks.verified";

    /** Beam {@link Counter} name incremented for every rejected Paymos webhook routed to dead letters. */
    public static final String METRIC_REJECTED = "paymos.webhooks.rejected";

    /** Output {@link TupleTag} carrying verified {@link VerifiedPaymosEvent} records. */
    public static final TupleTag<VerifiedPaymosEvent> VERIFIED_EVENTS = new TupleTag<>() {
        private static final long serialVersionUID = 1L;
    };

    /** Output {@link TupleTag} carrying scrubbed {@link PaymosDeadLetter} records. */
    public static final TupleTag<PaymosDeadLetter> DEAD_LETTERS = new TupleTag<>() {
        private static final long serialVersionUID = 1L;
    };

    private static final String SAFE_SECRET_PROVIDER_FAILURE_DETAIL =
            "Configured webhook signing secret provider failed to resolve a valid webhook secret.";

    private static final Set<String> CANONICAL_METRIC_REASONS = Set.of(
            "invalid_secret",
            "too_many_secrets",
            "invalid_clock",
            "invalid_tolerance",
            "invalid_payload",
            "payload_too_large",
            "forbidden_header_alias",
            "malformed_header",
            "timestamp_skew",
            "signature_mismatch",
            "invalid_envelope",
            "invalid_webhook_payload",
            "unsupported_event_type",
            "invalid_paid_late_state",
            "invalid_invoice_status",
            "unsupported_network",
            "deposit_only_network",
            "network_mismatch",
            "invalid_chain_id",
            "invalid_fee_percent",
            "invalid_financial_field",
            "unsupported_currency",
            "invalid_checkout_url",
            "environment_mismatch",
            "domain_violation"
    );

    /** Masked primary signing secret holder. */
    private final SecretSource primarySecretSource;
    /** Optional masked previous rotated signing secret holder. */
    private final SecretSource previousSecretSource;
    /** Replay protection tolerance window in seconds ({@code 0..86400}). */
    private final long toleranceSeconds;
    /** Expected Paymos environment ({@code "any"}, {@code "live"}, or {@code "sandbox"}). */
    private final String expectedEnvironment;
    /** Maximum accepted raw webhook payload size in bytes ({@code <= 1 MiB}). */
    private final int maxBodyBytes;

    private VerifyPaymosWebhooks(
            SecretSource primarySecretSource,
            SecretSource previousSecretSource,
            long toleranceSeconds,
            String expectedEnvironment,
            int maxBodyBytes
    ) {
        this.primarySecretSource = Objects.requireNonNull(primarySecretSource, "primarySecretSource");
        this.previousSecretSource = previousSecretSource;
        if (toleranceSeconds < PaymosCatalog.MIN_WEBHOOK_TOLERANCE_SECONDS
                || toleranceSeconds > PaymosCatalog.MAX_WEBHOOK_TOLERANCE_SECONDS) {
            throw new IllegalArgumentException(
                    "toleranceSeconds must be between "
                            + PaymosCatalog.MIN_WEBHOOK_TOLERANCE_SECONDS + " and "
                            + PaymosCatalog.MAX_WEBHOOK_TOLERANCE_SECONDS + ".");
        }
        if (maxBodyBytes < 1 || maxBodyBytes > PaymosCatalog.MAX_WEBHOOK_PAYLOAD_BYTES) {
            throw new IllegalArgumentException(
                    "maxBodyBytes must be between 1 and " + PaymosCatalog.MAX_WEBHOOK_PAYLOAD_BYTES + ".");
        }
        this.toleranceSeconds = toleranceSeconds;
        this.expectedEnvironment = normalizeExpectedEnvironment(expectedEnvironment);
        this.maxBodyBytes = maxBodyBytes;
    }

    /**
     * Creates a {@link VerifyPaymosWebhooks} transform backed by a static validated {@code whsec_*} secret.
     *
     * @param primarySecret valid primary {@code whsec_*} webhook signing secret
     * @return immutable configured {@link VerifyPaymosWebhooks} transform
     */
    public static VerifyPaymosWebhooks withSecret(String primarySecret) {
        if (!PaymosWebhookVerifier.isValidSecret(primarySecret)) {
            throw new IllegalArgumentException(
                    "primarySecret must be a valid Paymos signing secret without whitespace or control characters.");
        }
        return new VerifyPaymosWebhooks(
                SecretSource.ofStatic(primarySecret),
                null,
                PaymosCatalog.DEFAULT_WEBHOOK_TOLERANCE_SECONDS,
                "any",
                PaymosCatalog.DEFAULT_WEBHOOK_MAX_BODY_BYTES
        );
    }

    /**
     * Creates a {@link VerifyPaymosWebhooks} transform backed by an Apache Beam {@link ValueProvider}.
     *
     * @param primarySecretProvider Beam {@link ValueProvider} resolving the primary {@code whsec_*} secret
     * @return immutable configured {@link VerifyPaymosWebhooks} transform
     */
    public static VerifyPaymosWebhooks withSecretProvider(ValueProvider<String> primarySecretProvider) {
        Objects.requireNonNull(primarySecretProvider, "primarySecretProvider");
        return new VerifyPaymosWebhooks(
                SecretSource.ofValueProvider(primarySecretProvider),
                null,
                PaymosCatalog.DEFAULT_WEBHOOK_TOLERANCE_SECONDS,
                "any",
                PaymosCatalog.DEFAULT_WEBHOOK_MAX_BODY_BYTES
        );
    }

    /**
     * Creates a {@link VerifyPaymosWebhooks} transform backed by a custom {@link PaymosSecretSupplier}.
     *
     * @param primarySecretSupplier serializable supplier resolving the primary {@code whsec_*} secret
     * @return immutable configured {@link VerifyPaymosWebhooks} transform
     */
    public static VerifyPaymosWebhooks withSecretSupplier(PaymosSecretSupplier primarySecretSupplier) {
        Objects.requireNonNull(primarySecretSupplier, "primarySecretSupplier");
        return new VerifyPaymosWebhooks(
                SecretSource.ofSupplier(primarySecretSupplier),
                null,
                PaymosCatalog.DEFAULT_WEBHOOK_TOLERANCE_SECONDS,
                "any",
                PaymosCatalog.DEFAULT_WEBHOOK_MAX_BODY_BYTES
        );
    }

    /**
     * Returns a copy configured with an optional previous rotated {@code whsec_*} secret for zero-downtime rotation.
     *
     * @param previousSecret previous {@code whsec_*} signing secret, or {@code null} to clear
     * @return updated immutable transform
     */
    public VerifyPaymosWebhooks withPreviousSecret(String previousSecret) {
        if (previousSecret == null) {
            return new VerifyPaymosWebhooks(primarySecretSource, null, toleranceSeconds, expectedEnvironment, maxBodyBytes);
        }
        if (!PaymosWebhookVerifier.isValidSecret(previousSecret)) {
            throw new IllegalArgumentException(
                    "previousSecret must be null or a valid Paymos signing secret without whitespace or control characters.");
        }
        return new VerifyPaymosWebhooks(
                primarySecretSource,
                SecretSource.ofStatic(previousSecret),
                toleranceSeconds,
                expectedEnvironment,
                maxBodyBytes
        );
    }

    /**
     * Returns a copy configured with an optional Beam {@link ValueProvider} for the previous rotated secret.
     *
     * @param previousSecretProvider previous secret provider, or {@code null} to clear
     * @return updated immutable transform
     */
    public VerifyPaymosWebhooks withPreviousSecretProvider(ValueProvider<String> previousSecretProvider) {
        SecretSource prev = previousSecretProvider == null ? null : SecretSource.ofValueProvider(previousSecretProvider);
        return new VerifyPaymosWebhooks(primarySecretSource, prev, toleranceSeconds, expectedEnvironment, maxBodyBytes);
    }

    /**
     * Returns a copy configured with an optional {@link PaymosSecretSupplier} for the previous rotated secret.
     *
     * @param previousSecretSupplier previous secret supplier, or {@code null} to clear
     * @return updated immutable transform
     */
    public VerifyPaymosWebhooks withPreviousSecretSupplier(PaymosSecretSupplier previousSecretSupplier) {
        SecretSource prev = previousSecretSupplier == null ? null : SecretSource.ofSupplier(previousSecretSupplier);
        return new VerifyPaymosWebhooks(primarySecretSource, prev, toleranceSeconds, expectedEnvironment, maxBodyBytes);
    }

    /**
     * Returns a copy with the specified replay protection tolerance window in seconds ({@code 0..86400}).
     *
     * @param toleranceSeconds replay tolerance in seconds
     * @return updated immutable transform
     */
    public VerifyPaymosWebhooks withToleranceSeconds(long toleranceSeconds) {
        return new VerifyPaymosWebhooks(
                primarySecretSource,
                previousSecretSource,
                toleranceSeconds,
                expectedEnvironment,
                maxBodyBytes
        );
    }

    /**
     * Returns a copy restricting accepted deliveries to {@code "live"}, {@code "sandbox"}, or {@code "any"}.
     *
     * @param expectedEnvironment expected environment ({@code "live"}, {@code "sandbox"}, {@code "any"}, or {@code null})
     * @return updated immutable transform
     */
    public VerifyPaymosWebhooks withExpectedEnvironment(String expectedEnvironment) {
        return new VerifyPaymosWebhooks(
                primarySecretSource,
                previousSecretSource,
                toleranceSeconds,
                expectedEnvironment,
                maxBodyBytes
        );
    }

    /**
     * Returns a copy with the maximum accepted raw webhook body size in bytes ({@code 1..1048576}).
     *
     * @param maxBodyBytes max body size in bytes ({@code <= 1 MiB})
     * @return updated immutable transform
     */
    public VerifyPaymosWebhooks withMaxBodyBytes(int maxBodyBytes) {
        return new VerifyPaymosWebhooks(
                primarySecretSource,
                previousSecretSource,
                toleranceSeconds,
                expectedEnvironment,
                maxBodyBytes
        );
    }

    /**
     * Returns the configured replay protection tolerance in seconds.
     *
     * @return tolerance seconds
     */
    public long toleranceSeconds() {
        return toleranceSeconds;
    }

    /**
     * Returns the configured expected environment ({@code "any"}, {@code "live"}, or {@code "sandbox"}).
     *
     * @return expected environment
     */
    public String expectedEnvironment() {
        return expectedEnvironment;
    }

    /**
     * Returns the configured maximum body size in bytes.
     *
     * @return max body bytes
     */
    public int maxBodyBytes() {
        return maxBodyBytes;
    }

    @Override
    public PCollectionTuple expand(PCollection<RawWebhookEnvelope> input) {
        PCollectionTuple outputs = input.apply(
                "VerifySignatureAndDomain",
                ParDo.of(new VerifyWebhookDoFn(
                        primarySecretSource,
                        previousSecretSource,
                        toleranceSeconds,
                        expectedEnvironment,
                        maxBodyBytes
                )).withOutputTags(VERIFIED_EVENTS, TupleTagList.of(DEAD_LETTERS))
        );
        outputs.get(VERIFIED_EVENTS).setCoder(VerifiedPaymosEventCoder.of());
        outputs.get(DEAD_LETTERS).setCoder(PaymosDeadLetterCoder.of());
        return outputs;
    }

    @Override
    public void populateDisplayData(DisplayData.Builder builder) {
        super.populateDisplayData(builder);
        populateMaskedDisplayData(builder, previousSecretSource != null, toleranceSeconds, expectedEnvironment, maxBodyBytes);
    }

    @Override
    public String toString() {
        return "VerifyPaymosWebhooks[primarySecret=****"
                + ", previousSecret=" + (previousSecretSource != null ? "****" : "(not configured)")
                + ", toleranceSeconds=" + toleranceSeconds
                + ", expectedEnvironment=" + expectedEnvironment
                + ", maxBodyBytes=" + maxBodyBytes
                + "]";
    }

    private static void populateMaskedDisplayData(
            DisplayData.Builder builder,
            boolean hasPreviousSecret,
            long toleranceSeconds,
            String expectedEnvironment,
            int maxBodyBytes
    ) {
        builder.add(DisplayData.item("primarySecret", "****")
                .withLabel("Primary Webhook Signing Secret"));
        builder.add(DisplayData.item("previousSecret", hasPreviousSecret ? "****" : "(not configured)")
                .withLabel("Previous Rotated Webhook Signing Secret"));
        builder.add(DisplayData.item("toleranceSeconds", toleranceSeconds)
                .withLabel("Replay Tolerance (seconds)"));
        builder.add(DisplayData.item("expectedEnvironment", expectedEnvironment)
                .withLabel("Expected Paymos Environment"));
        builder.add(DisplayData.item("maxBodyBytes", maxBodyBytes)
                .withLabel("Maximum Body Size (bytes)"));
    }

    private static String normalizeExpectedEnvironment(String raw) {
        if (raw == null || raw.isBlank()) {
            return "any";
        }
        String normalized = raw.trim().toLowerCase(Locale.ROOT);
        if ("any".equals(normalized) || "live".equals(normalized) || "sandbox".equals(normalized)) {
            return normalized;
        }
        throw new IllegalArgumentException(
                "expectedEnvironment must be 'any', 'live', or 'sandbox'.");
    }

    private static final class SecretSource implements Serializable {
        private static final long serialVersionUID = 1L;

        private final String staticSecret;
        private final ValueProvider<String> valueProvider;
        private final PaymosSecretSupplier supplier;

        private SecretSource(String staticSecret, ValueProvider<String> valueProvider, PaymosSecretSupplier supplier) {
            this.staticSecret = staticSecret;
            this.valueProvider = valueProvider;
            this.supplier = supplier;
        }

        static SecretSource ofStatic(String secret) {
            return new SecretSource(secret, null, null);
        }

        static SecretSource ofValueProvider(ValueProvider<String> provider) {
            return new SecretSource(null, provider, null);
        }

        static SecretSource ofSupplier(PaymosSecretSupplier supplier) {
            return new SecretSource(null, null, supplier);
        }

        String resolve() {
            if (staticSecret != null) {
                return staticSecret;
            }
            if (valueProvider != null) {
                return valueProvider.get();
            }
            return supplier != null ? supplier.get() : null;
        }

        @Override
        public String toString() {
            return "****";
        }
    }

    private static final class VerifyWebhookDoFn extends DoFn<RawWebhookEnvelope, VerifiedPaymosEvent> {
        private static final long serialVersionUID = 1L;

        private final SecretSource primarySecretSource;
        private final SecretSource previousSecretSource;
        private final long toleranceSeconds;
        private final String expectedEnvironment;
        private final int maxBodyBytes;

        private final Counter verifiedCounter;
        private final Counter rejectedCounter;

        private transient Map<String, Counter> rejectedReasonCounters;
        private transient String bundlePrimarySecret;
        private transient String bundlePreviousSecret;
        private transient String[] bundleActiveSecrets;
        private transient boolean bundleSecretResolutionFailed;

        VerifyWebhookDoFn(
                SecretSource primarySecretSource,
                SecretSource previousSecretSource,
                long toleranceSeconds,
                String expectedEnvironment,
                int maxBodyBytes
        ) {
            this.primarySecretSource = primarySecretSource;
            this.previousSecretSource = previousSecretSource;
            this.toleranceSeconds = toleranceSeconds;
            this.expectedEnvironment = expectedEnvironment;
            this.maxBodyBytes = maxBodyBytes;
            this.verifiedCounter = Metrics.counter(METRICS_NAMESPACE, METRIC_VERIFIED);
            this.rejectedCounter = Metrics.counter(METRICS_NAMESPACE, METRIC_REJECTED);
        }

        @Setup
        public void setup() {
            Map<String, Counter> counters = new HashMap<>(CANONICAL_METRIC_REASONS.size() * 2);
            for (String reason : CANONICAL_METRIC_REASONS) {
                counters.put(reason, Metrics.counter(METRICS_NAMESPACE, METRIC_REJECTED + "." + reason));
            }
            this.rejectedReasonCounters = counters;
        }

        @StartBundle
        public void startBundle() {
            this.bundlePrimarySecret = null;
            this.bundlePreviousSecret = null;
            this.bundleSecretResolutionFailed = false;
            try {
                this.bundlePrimarySecret = primarySecretSource.resolve();
            } catch (RuntimeException ex) {
                this.bundleSecretResolutionFailed = true;
            }
            if (!this.bundleSecretResolutionFailed && previousSecretSource != null) {
                try {
                    this.bundlePreviousSecret = previousSecretSource.resolve();
                } catch (RuntimeException ex) {
                    this.bundleSecretResolutionFailed = true;
                }
            }
            this.bundleActiveSecrets = collectActiveSecrets(this.bundlePrimarySecret, this.bundlePreviousSecret);
        }

        @FinishBundle
        public void finishBundle() {
            this.bundlePrimarySecret = null;
            this.bundlePreviousSecret = null;
            this.bundleActiveSecrets = new String[0];
            this.bundleSecretResolutionFailed = false;
        }

        @ProcessElement
        public void processElement(ProcessContext context) {
            RawWebhookEnvelope envelope = context.element();
            String[] activeSecrets = bundleActiveSecrets != null ? bundleActiveSecrets : new String[0];

            if (bundleSecretResolutionFailed) {
                emitDeadLetter(
                        context,
                        "invalid_secret",
                        500,
                        "Invalid Webhook Secret Configuration",
                        SAFE_SECRET_PROVIDER_FAILURE_DETAIL,
                        envelope != null ? envelope.sourceId() : null,
                        envelope != null ? envelope.receivedAtEpochSeconds() : 0L,
                        envelope != null ? envelope.rawBodyUnsafe() : null,
                        activeSecrets
                );
                return;
            }

            if (envelope == null) {
                emitDeadLetter(
                        context,
                        "invalid_payload",
                        400,
                        "Invalid Webhook Payload",
                        "Webhook envelope element must not be null.",
                        null,
                        0L,
                        null,
                        activeSecrets
                );
                return;
            }

            byte[] rawBody = envelope.rawBodyUnsafe();
            long receivedAt = envelope.receivedAtEpochSeconds();
            String sourceId = envelope.sourceId();

            String effectiveSignatureHeader;
            if (!envelope.headers().isEmpty()) {
                PaymosWebhookVerifier.HeaderExtraction extracted =
                        PaymosWebhookVerifier.extractFromSingleValueHeaders(envelope.headers());
                if (extracted.failureReason() != null && !extracted.missingSignatureHeader()) {
                    // Forbidden header alias, duplicate X-Webhook-Signature, or invalid RFC 9110 header name
                    FailureMapping mapped = mapFailure(extracted.failureReason());
                    emitDeadLetter(
                            context,
                            mapped.reasonCode(),
                            mapped.httpStatus(),
                            mapped.title(),
                            extracted.failureMessage(),
                            sourceId,
                            receivedAt,
                            rawBody,
                            activeSecrets
                    );
                    return;
                }
                if (extracted.missingSignatureHeader()) {
                    // Non-signature headers (for example Content-Type) supplied alongside direct signatureHeader
                    if (envelope.signatureHeader() != null && !envelope.signatureHeader().isBlank()) {
                        effectiveSignatureHeader = envelope.signatureHeader();
                    } else {
                        emitDeadLetter(
                                context,
                                "malformed_header",
                                401,
                                "Malformed Signature Header",
                                extracted.failureMessage(),
                                sourceId,
                                receivedAt,
                                rawBody,
                                activeSecrets
                        );
                        return;
                    }
                } else {
                    // X-Webhook-Signature found in headers; if direct signatureHeader is ALSO set, enforce strict equality
                    String mappedSig = extracted.signatureHeader();
                    if (envelope.signatureHeader() != null
                            && !envelope.signatureHeader().isBlank()
                            && !envelope.signatureHeader().equals(mappedSig)) {
                        emitDeadLetter(
                                context,
                                "malformed_header",
                                401,
                                "Malformed Signature Header",
                                "Direct signatureHeader conflicts with X-Webhook-Signature in headers map.",
                                sourceId,
                                receivedAt,
                                rawBody,
                                activeSecrets
                        );
                        return;
                    }
                    effectiveSignatureHeader = mappedSig;
                }
            } else {
                effectiveSignatureHeader = envelope.signatureHeader();
            }

            PaymosWebhookVerifier.VerificationResult result = PaymosWebhookVerifier.verify(
                    bundlePrimarySecret,
                    bundlePreviousSecret,
                    effectiveSignatureHeader,
                    rawBody,
                    Long.valueOf(receivedAt),
                    Long.valueOf(toleranceSeconds),
                    maxBodyBytes
            );
            handleVerificationResult(context, result, rawBody, receivedAt, sourceId, activeSecrets);
        }

        private void handleVerificationResult(
                ProcessContext context,
                PaymosWebhookVerifier.VerificationResult result,
                byte[] rawBody,
                long receivedAt,
                String sourceId,
                String[] activeSecrets
        ) {
            if (!result.valid()) {
                FailureMapping mapped = mapFailure(result.reason());
                emitDeadLetter(
                        context,
                        mapped.reasonCode(),
                        mapped.httpStatus(),
                        mapped.title(),
                        result.message(),
                        sourceId,
                        receivedAt,
                        rawBody,
                        activeSecrets
                );
                return;
            }

            PaymosWebhookVerifier.ParsedEvent parsed = result.event();
            if (parsed == null) {
                emitDeadLetter(
                        context,
                        "invalid_envelope",
                        400,
                        "Invalid Webhook Envelope",
                        "Signed webhook payload failed strict RFC 8259 JSON parsing or lacked required envelope fields.",
                        sourceId,
                        receivedAt,
                        rawBody,
                        activeSecrets
                );
                return;
            }

            PaymosWebhookVerifier.DomainCheckResult domainCheck = PaymosWebhookVerifier.validateDomainInvariants(parsed);
            if (!domainCheck.valid()) {
                emitDeadLetter(
                        context,
                        domainCheck.code() != null ? domainCheck.code() : "domain_violation",
                        400,
                        "Webhook Domain Validation Failed",
                        domainCheck.message(),
                        sourceId,
                        receivedAt,
                        rawBody,
                        activeSecrets
                );
                return;
            }

            if (!matchesExpectedEnvironment(parsed.isTestFlag(), expectedEnvironment)) {
                emitDeadLetter(
                        context,
                        "environment_mismatch",
                        400,
                        "Environment Mismatch",
                        "Webhook data.is_test does not match configured expectedEnvironment=" + expectedEnvironment + ".",
                        sourceId,
                        receivedAt,
                        rawBody,
                        activeSecrets
                );
                return;
            }

            String rawJson = PaymosWebhookVerifier.decodeStrictUtf8Body(rawBody);
            if (rawJson == null) {
                emitDeadLetter(
                        context,
                        "invalid_envelope",
                        400,
                        "Invalid UTF-8 Payload",
                        "Webhook payload must be valid UTF-8.",
                        sourceId,
                        receivedAt,
                        rawBody,
                        activeSecrets
                );
                return;
            }

            VerifiedPaymosEvent verified = toVerifiedEvent(parsed, rawJson);
            verifiedCounter.inc();
            context.output(VERIFIED_EVENTS, verified);
        }

        private void emitDeadLetter(
                ProcessContext context,
                String reasonCode,
                int httpStatus,
                String title,
                String detail,
                String sourceId,
                long receivedAt,
                byte[] rawBody,
                String[] activeSecrets
        ) {
            String safeMetricReason = CANONICAL_METRIC_REASONS.contains(reasonCode)
                    ? reasonCode
                    : "domain_violation";
            rejectedCounter.inc();
            Counter reasonCounter = rejectedReasonCounters != null
                    ? rejectedReasonCounters.get(safeMetricReason)
                    : null;
            if (reasonCounter != null) {
                reasonCounter.inc();
            } else {
                Metrics.counter(METRICS_NAMESPACE, METRIC_REJECTED + "." + safeMetricReason).inc();
            }

            PaymosDeadLetter deadLetter = PaymosDeadLetter.create(
                    reasonCode,
                    httpStatus,
                    title,
                    detail,
                    sourceId,
                    receivedAt,
                    rawBody,
                    activeSecrets
            );
            context.output(DEAD_LETTERS, deadLetter);
        }

        @Override
        public void populateDisplayData(DisplayData.Builder builder) {
            super.populateDisplayData(builder);
            populateMaskedDisplayData(
                    builder,
                    previousSecretSource != null,
                    toleranceSeconds,
                    expectedEnvironment,
                    maxBodyBytes
            );
        }

        private static String[] collectActiveSecrets(String primary, String previous) {
            List<String> list = new ArrayList<>(2);
            if (primary != null && !primary.isEmpty()) {
                list.add(primary);
            }
            if (previous != null && !previous.isEmpty()) {
                list.add(previous);
            }
            return list.toArray(String[]::new);
        }

        private static boolean matchesExpectedEnvironment(Boolean isTestFlag, String expected) {
            if ("any".equals(expected)) {
                return true;
            }
            if ("live".equals(expected)) {
                return Boolean.FALSE.equals(isTestFlag);
            }
            if ("sandbox".equals(expected)) {
                return Boolean.TRUE.equals(isTestFlag);
            }
            return false;
        }

        private record CoupledCurrencyAmount(String currency, String amount) {
        }

        private static CoupledCurrencyAmount extractCoupledCurrencyAmount(
                Map<String, Object> payment,
                Map<String, Object> data,
                Map<String, Object> order
        ) {
            // Tier 1: payment object (crypto settlement amount paired strictly with payment currency)
            String paymentAmount = firstNonBlank(
                    PaymosJson.getString(payment, "paid"),
                    PaymosJson.getString(payment, "expected"),
                    PaymosJson.getString(payment, "net")
            );
            if (paymentAmount != null) {
                String paymentCurrency = normalizeUpper(firstNonBlank(
                        PaymosJson.getString(payment, "currency"),
                        PaymosJson.getString(data, "currency")
                ));
                return new CoupledCurrencyAmount(paymentCurrency, paymentAmount);
            }

            // Tier 2: top-level data object (withdrawals, refunds, payment channel deposits)
            String dataAmount = firstNonBlank(
                    PaymosJson.getString(data, "gross"),
                    PaymosJson.getString(data, "amount"),
                    PaymosJson.getString(data, "net")
            );
            if (dataAmount != null) {
                String dataCurrency = normalizeUpper(PaymosJson.getString(data, "currency"));
                return new CoupledCurrencyAmount(dataCurrency, dataAmount);
            }

            // Tier 3: order object (fiat or crypto requested amount paired strictly with order currency)
            String orderAmount = PaymosJson.getString(order, "amount");
            if (orderAmount != null && !orderAmount.isBlank()) {
                String orderCurrency = normalizeUpper(PaymosJson.getString(order, "currency"));
                return new CoupledCurrencyAmount(orderCurrency, orderAmount);
            }

            // Fallback: no amount present on any tier -> expose currency-only context
            String fallbackCurrency = normalizeUpper(firstNonBlank(
                    PaymosJson.getString(payment, "currency"),
                    PaymosJson.getString(data, "currency"),
                    PaymosJson.getString(order, "currency")
            ));
            return new CoupledCurrencyAmount(fallbackCurrency, null);
        }

        private static VerifiedPaymosEvent toVerifiedEvent(
                PaymosWebhookVerifier.ParsedEvent parsed,
                String rawJson
        ) {
            Map<String, Object> data = parsed.data();
            Map<String, Object> order = PaymosJson.getObject(data, "order");
            Map<String, Object> payment = PaymosJson.getObject(data, "payment");

            String status = normalizeLower(PaymosJson.getString(data, "status"));
            CoupledCurrencyAmount coupled = extractCoupledCurrencyAmount(payment, data, order);

            String network = normalizeUpper(firstNonBlank(
                    PaymosJson.getString(payment, "network"),
                    PaymosJson.getString(data, "network"),
                    PaymosJson.getString(order, "network")
            ));
            if (network == null) {
                Long chainId = PaymosJson.getLong(payment, "chain_id");
                if (chainId == null) {
                    chainId = PaymosJson.getLong(data, "chain_id");
                }
                if (chainId == null) {
                    chainId = PaymosJson.getLong(order, "chain_id");
                }
                if (chainId != null) {
                    network = PaymosCatalog.networkForChainId(chainId);
                }
            }

            String invoiceId = PaymosJson.getString(data, "invoice_id");
            String withdrawalId = PaymosJson.getString(data, "withdrawal_id");
            String paymentChannelId = firstNonBlank(
                    PaymosJson.getString(data, "payment_channel_id"),
                    PaymosJson.getString(data, "channel_id")
            );
            String externalOrderId = firstNonBlank(
                    PaymosJson.getString(data, "external_order_id"),
                    PaymosJson.getString(order, "external_id"),
                    PaymosJson.getString(data, "payment_channel_external_id")
            );
            String hostedCheckoutUrl = firstNonBlank(
                    PaymosJson.getString(data, "hosted_checkout_url"),
                    PaymosJson.getString(data, "payment_url"),
                    PaymosJson.getString(data, "checkout_url")
            );
            Long paidLateAt = PaymosJson.getLong(data, "paid_late_at");
            Long completedAt = PaymosJson.getLong(data, "completed_at");

            return new VerifiedPaymosEvent(
                    parsed.eventId(),
                    parsed.eventType(),
                    parsed.version(),
                    parsed.occurredAt(),
                    parsed.isTest(),
                    parsed.resourceId(),
                    status,
                    coupled.currency(),
                    network,
                    coupled.amount(),
                    invoiceId,
                    withdrawalId,
                    externalOrderId,
                    paymentChannelId,
                    hostedCheckoutUrl,
                    paidLateAt,
                    completedAt,
                    rawJson
            );
        }

        private record FailureMapping(String reasonCode, int httpStatus, String title) {
        }

        private static FailureMapping mapFailure(PaymosWebhookVerifier.FailureReason reason) {
            if (reason == null) {
                return new FailureMapping("signature_mismatch", 401, "Webhook Signature Verification Failed");
            }
            return switch (reason) {
                case INVALID_SECRET -> new FailureMapping("invalid_secret", 500, "Invalid Webhook Secret Configuration");
                case TOO_MANY_SECRETS -> new FailureMapping("too_many_secrets", 500, "Too Many Webhook Secrets Configured");
                case INVALID_CLOCK -> new FailureMapping("invalid_clock", 400, "Invalid Verification Clock");
                case INVALID_TOLERANCE -> new FailureMapping("invalid_tolerance", 500, "Invalid Replay Tolerance");
                case INVALID_PAYLOAD -> new FailureMapping("invalid_payload", 400, "Invalid Webhook Payload");
                case PAYLOAD_TOO_LARGE -> new FailureMapping("payload_too_large", 413, "Payload Too Large");
                case FORBIDDEN_HEADER_ALIAS -> new FailureMapping("forbidden_header_alias", 400, "Forbidden Signature Header Alias");
                case MALFORMED_HEADER -> new FailureMapping("malformed_header", 401, "Malformed Signature Header");
                case TIMESTAMP_SKEW -> new FailureMapping("timestamp_skew", 401, "Timestamp Outside Replay Window");
                case SIGNATURE_MISMATCH -> new FailureMapping("signature_mismatch", 401, "Invalid Webhook Signature");
                case INVALID_ENVELOPE -> new FailureMapping("invalid_envelope", 400, "Invalid Webhook Envelope");
                case DOMAIN_VIOLATION -> new FailureMapping("domain_violation", 400, "Webhook Domain Validation Failed");
            };
        }

        private static String firstNonBlank(String... values) {
            for (String v : values) {
                if (v != null && !v.isBlank()) {
                    return v;
                }
            }
            return null;
        }

        private static String normalizeLower(String value) {
            return value == null || value.isBlank() ? null : value.trim().toLowerCase(Locale.ROOT);
        }

        private static String normalizeUpper(String value) {
            return value == null || value.isBlank() ? null : value.trim().toUpperCase(Locale.ROOT);
        }
    }
}
