package io.paymos.beam;

import java.io.Serializable;
import java.math.BigDecimal;
import java.util.Objects;
import java.util.Optional;
import org.apache.beam.sdk.coders.DefaultCoder;

/**
 * Immutable Apache Beam record representing a cryptographically verified and domain-validated
 * Paymos webhook event emitted on {@link VerifyPaymosWebhooks#VERIFIED_EVENTS}.
 *
 * <p>All monetary quantities are strictly validated canonical non-negative decimal strings
 * ({@link #amountDecimalString()}, up to 18 decimal places) and exposed as exact
 * {@link BigDecimal} values via {@link #amountAsBigDecimal()} — never as IEEE-754 floating-point
 * numbers.
 */
@DefaultCoder(VerifiedPaymosEventCoder.class)
public final class VerifiedPaymosEvent implements Serializable {

    private static final long serialVersionUID = 1L;

    /** Canonical delivery identifier ({@code event_id}). */
    private final String eventId;
    /** Canonical Paymos wire event type ({@code event_type}). */
    private final String eventType;
    /** Positive webhook schema version. */
    private final int version;
    /** Occurrence Unix epoch timestamp in seconds. */
    private final long occurredAt;
    /** {@code true} for Sandbox events, {@code false} for Production events. */
    private final boolean isTest;
    /** Canonical resource identifier for partition ordering. */
    private final String resourceId;
    /** Wire status token, or {@code null}. */
    private final String status;
    /** Normalized currency or crypto asset symbol, or {@code null}. */
    private final String currency;
    /** Normalized blockchain network wire code, or {@code null}. */
    private final String network;
    /** Exact canonical decimal amount string, or {@code null}. */
    private final String amountDecimalString;
    /** Canonical {@code invoice_id}, or {@code null}. */
    private final String invoiceId;
    /** Canonical {@code withdrawal_id}, or {@code null}. */
    private final String withdrawalId;
    /** Merchant external order or channel reference, or {@code null}. */
    private final String externalOrderId;
    /** Canonical {@code payment_channel_id}, or {@code null}. */
    private final String paymentChannelId;
    /** Allowlisted Hosted Checkout URL bound to {@code invoiceId}, or {@code null}. */
    private final String hostedCheckoutUrl;
    /** Write-once late-payment Unix timestamp in seconds, or {@code null}. */
    private final Long paidLateAt;
    /** Write-once completion Unix timestamp in seconds, or {@code null}. */
    private final Long completedAt;
    /** Exact verified UTF-8 JSON payload. */
    private final String rawPayloadJson;

    /**
     * Constructs an immutable verified Paymos webhook event without a {@code completedAt} timestamp.
     *
     * @param eventId canonical delivery identifier ({@code event_id})
     * @param eventType canonical wire event type ({@code event_type})
     * @param version positive schema version
     * @param occurredAt positive Unix epoch seconds ({@code occurred_at})
     * @param isTest {@code true} for Sandbox events, {@code false} for Production events
     * @param resourceId canonical resource identifier for partition ordering
     * @param status wire status token, or {@code null}
     * @param currency normalized currency or crypto asset symbol, or {@code null}
     * @param network normalized blockchain network wire code, or {@code null}
     * @param amountDecimalString exact canonical decimal amount string, or {@code null}
     * @param invoiceId canonical {@code invoice_id}, or {@code null}
     * @param withdrawalId canonical {@code withdrawal_id}, or {@code null}
     * @param externalOrderId merchant external order or channel reference, or {@code null}
     * @param paymentChannelId canonical {@code payment_channel_id}, or {@code null}
     * @param hostedCheckoutUrl validated Hosted Checkout URL bound to {@code invoiceId}, or {@code null}
     * @param paidLateAt late-payment Unix timestamp in seconds, or {@code null}
     * @param rawPayloadJson exact verified UTF-8 JSON payload
     */
    public VerifiedPaymosEvent(
            String eventId,
            String eventType,
            int version,
            long occurredAt,
            boolean isTest,
            String resourceId,
            String status,
            String currency,
            String network,
            String amountDecimalString,
            String invoiceId,
            String withdrawalId,
            String externalOrderId,
            String paymentChannelId,
            String hostedCheckoutUrl,
            Long paidLateAt,
            String rawPayloadJson
    ) {
        this(
                eventId,
                eventType,
                version,
                occurredAt,
                isTest,
                resourceId,
                status,
                currency,
                network,
                amountDecimalString,
                invoiceId,
                withdrawalId,
                externalOrderId,
                paymentChannelId,
                hostedCheckoutUrl,
                paidLateAt,
                null,
                rawPayloadJson
        );
    }

    /**
     * Constructs an immutable verified Paymos webhook event with full lifecycle timestamps.
     *
     * @param eventId canonical delivery identifier ({@code event_id})
     * @param eventType canonical wire event type ({@code event_type})
     * @param version positive schema version
     * @param occurredAt positive Unix epoch seconds ({@code occurred_at})
     * @param isTest {@code true} for Sandbox events, {@code false} for Production events
     * @param resourceId canonical resource identifier for partition ordering
     * @param status wire status token, or {@code null}
     * @param currency normalized currency or crypto asset symbol, or {@code null}
     * @param network normalized blockchain network wire code, or {@code null}
     * @param amountDecimalString exact canonical non-negative decimal amount string, or {@code null}
     * @param invoiceId canonical {@code invoice_id}, or {@code null}
     * @param withdrawalId canonical {@code withdrawal_id}, or {@code null}
     * @param externalOrderId merchant external order or channel reference, or {@code null}
     * @param paymentChannelId canonical {@code payment_channel_id}, or {@code null}
     * @param hostedCheckoutUrl validated Hosted Checkout URL bound to {@code invoiceId}, or {@code null}
     * @param paidLateAt late-payment Unix timestamp in seconds, or {@code null}
     * @param completedAt completion Unix timestamp in seconds, or {@code null}
     * @param rawPayloadJson exact verified UTF-8 JSON payload
     */
    public VerifiedPaymosEvent(
            String eventId,
            String eventType,
            int version,
            long occurredAt,
            boolean isTest,
            String resourceId,
            String status,
            String currency,
            String network,
            String amountDecimalString,
            String invoiceId,
            String withdrawalId,
            String externalOrderId,
            String paymentChannelId,
            String hostedCheckoutUrl,
            Long paidLateAt,
            Long completedAt,
            String rawPayloadJson
    ) {
        this.eventId = Objects.requireNonNull(eventId, "eventId");
        this.eventType = Objects.requireNonNull(eventType, "eventType");
        if (version < 1) {
            throw new IllegalArgumentException("version must be >= 1.");
        }
        if (occurredAt <= 0L || occurredAt > PaymosCatalog.MAX_UNIX_TIMESTAMP) {
            throw new IllegalArgumentException("occurredAt must be a positive 1..12-digit Unix timestamp.");
        }
        if (amountDecimalString != null && !PaymosCatalog.isValidDecimalAmountString(amountDecimalString)) {
            throw new IllegalArgumentException(
                    "amountDecimalString must be null or a canonical non-negative decimal string (up to 18 decimal places).");
        }
        if (paidLateAt != null && (paidLateAt <= 0L || paidLateAt > PaymosCatalog.MAX_UNIX_TIMESTAMP)) {
            throw new IllegalArgumentException("paidLateAt must be null or a positive 1..12-digit Unix timestamp.");
        }
        if (completedAt != null && (completedAt <= 0L || completedAt > PaymosCatalog.MAX_UNIX_TIMESTAMP)) {
            throw new IllegalArgumentException("completedAt must be null or a positive 1..12-digit Unix timestamp.");
        }
        this.version = version;
        this.occurredAt = occurredAt;
        this.isTest = isTest;
        this.resourceId = Objects.requireNonNull(resourceId, "resourceId");
        this.status = status;
        this.currency = currency;
        this.network = network;
        this.amountDecimalString = amountDecimalString;
        this.invoiceId = invoiceId;
        this.withdrawalId = withdrawalId;
        this.externalOrderId = externalOrderId;
        this.paymentChannelId = paymentChannelId;
        this.hostedCheckoutUrl = hostedCheckoutUrl;
        this.paidLateAt = paidLateAt;
        this.completedAt = completedAt;
        this.rawPayloadJson = Objects.requireNonNull(rawPayloadJson, "rawPayloadJson");
    }

    /**
     * Returns the canonical delivery identifier ({@code event_id}).
     *
     * @return delivery identifier
     */
    public String eventId() {
        return eventId;
    }

    /**
     * Returns one of the 18 canonical Paymos webhook event types.
     *
     * @return wire event type
     */
    public String eventType() {
        return eventType;
    }

    /**
     * Returns the parsed {@link PaymosCatalog.WebhookEventType} enum, or {@code null}.
     *
     * @return parsed event type enum or {@code null}
     */
    public PaymosCatalog.WebhookEventType parsedEventType() {
        return PaymosCatalog.WebhookEventType.fromWireValue(eventType);
    }

    /**
     * Returns the webhook schema version.
     *
     * @return schema version
     */
    public int version() {
        return version;
    }

    /**
     * Returns the Unix epoch timestamp in seconds when the event occurred.
     *
     * @return occurrence timestamp in Unix seconds
     */
    public long occurredAt() {
        return occurredAt;
    }

    /**
     * Returns {@code true} if this event originated in Paymos Sandbox ({@code is_test == true}).
     *
     * @return {@code true} for Sandbox, {@code false} for Production
     */
    public boolean isTest() {
        return isTest;
    }

    /**
     * Returns {@code "sandbox"} when {@link #isTest()} is {@code true}, or {@code "live"} otherwise.
     *
     * @return environment name
     */
    public String environmentName() {
        return isTest ? "sandbox" : "live";
    }

    /**
     * Returns the canonical resource identifier ({@code invoice_id}, {@code withdrawal_id},
     * {@code payment_channel_id}, {@code channel_id}, {@code id}, or {@code eventId}).
     *
     * @return resource identifier
     */
    public String resourceId() {
        return resourceId;
    }

    /**
     * Returns the wire status token from {@code data.status}, or {@code null}.
     *
     * @return status token or {@code null}
     */
    public String status() {
        return status;
    }

    /**
     * Parses {@link #status()} into {@link PaymosCatalog.InvoiceStatus}, or {@code null} if not an invoice status.
     *
     * @return parsed invoice status or {@code null}
     */
    public PaymosCatalog.InvoiceStatus parsedInvoiceStatus() {
        return status == null ? null : PaymosCatalog.InvoiceStatus.fromWireValue(status);
    }

    /**
     * Returns the normalized currency or crypto asset symbol, or {@code null}.
     *
     * @return currency symbol or {@code null}
     */
    public String currency() {
        return currency;
    }

    /**
     * Returns the normalized blockchain network wire code, or {@code null}.
     *
     * @return network code or {@code null}
     */
    public String network() {
        return network;
    }

    /**
     * Returns the exact canonical decimal amount string from the wire payload, or {@code null}.
     *
     * @return canonical decimal amount string or {@code null}
     */
    public String amountDecimalString() {
        return amountDecimalString;
    }

    /**
     * Parses {@link #amountDecimalString()} into an exact arbitrary-precision {@link BigDecimal}.
     *
     * @return exact {@link BigDecimal} amount, or {@link Optional#empty()} when no amount is present
     */
    public Optional<BigDecimal> amountAsBigDecimal() {
        if (amountDecimalString == null || !PaymosCatalog.isValidDecimalAmountString(amountDecimalString)) {
            return Optional.empty();
        }
        return Optional.of(new BigDecimal(amountDecimalString));
    }

    /**
     * Returns the canonical {@code invoice_id}, or {@code null}.
     *
     * @return invoice ID or {@code null}
     */
    public String invoiceId() {
        return invoiceId;
    }

    /**
     * Returns the canonical {@code withdrawal_id}, or {@code null}.
     *
     * @return withdrawal ID or {@code null}
     */
    public String withdrawalId() {
        return withdrawalId;
    }

    /**
     * Returns the merchant external order or channel reference, or {@code null}.
     *
     * @return external order ID or {@code null}
     */
    public String externalOrderId() {
        return externalOrderId;
    }

    /**
     * Returns the canonical {@code payment_channel_id}, or {@code null}.
     *
     * @return payment channel ID or {@code null}
     */
    public String paymentChannelId() {
        return paymentChannelId;
    }

    /**
     * Returns the strictly allowlisted Hosted Checkout URL bound to {@code invoice_id}, or {@code null}.
     *
     * @return allowlisted Hosted Checkout URL or {@code null}
     */
    public String hostedCheckoutUrl() {
        return hostedCheckoutUrl;
    }

    /**
     * Returns the late-payment Unix timestamp in seconds when set, or {@code null}.
     *
     * @return {@code paid_late_at} Unix timestamp or {@code null}
     */
    public Long paidLateAt() {
        return paidLateAt;
    }

    /**
     * Returns the completion Unix timestamp in seconds from {@code data.completed_at} when set, or {@code null}.
     *
     * @return {@code completed_at} Unix timestamp or {@code null}
     */
    public Long completedAt() {
        return completedAt;
    }

    /**
     * Returns the exact verified UTF-8 JSON payload.
     *
     * @return verified JSON payload string
     */
    public String rawPayloadJson() {
        return rawPayloadJson;
    }

    /**
     * Returns the environment-isolated partition key {@code <live|test>:<resource_id>} for ordered
     * per-resource processing in Apache Beam {@code GroupByKey} / {@code Combine.perKey} transforms.
     *
     * @return partition key isolated by {@code is_test}
     */
    public String partitionKey() {
        return (isTest ? "test:" : "live:") + resourceId;
    }

    /**
     * Returns the environment-isolated delivery deduplication key {@code <live|test>:<event_id>}.
     *
     * @return deduplication key isolated by {@code is_test}
     */
    public String eventDeduplicationKey() {
        return (isTest ? "test:" : "live:") + eventId;
    }

    /**
     * Returns the environment-isolated invoice reconciliation key {@code <live|test>:<invoice_id>},
     * or {@code null} if {@link #invoiceId()} is absent.
     *
     * @return invoice partition key or {@code null}
     */
    public String invoicePartitionKey() {
        return invoiceId == null ? null : (isTest ? "test:" : "live:") + invoiceId;
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (!(obj instanceof VerifiedPaymosEvent other)) {
            return false;
        }
        return version == other.version
                && occurredAt == other.occurredAt
                && isTest == other.isTest
                && Objects.equals(eventId, other.eventId)
                && Objects.equals(eventType, other.eventType)
                && Objects.equals(resourceId, other.resourceId)
                && Objects.equals(status, other.status)
                && Objects.equals(currency, other.currency)
                && Objects.equals(network, other.network)
                && Objects.equals(amountDecimalString, other.amountDecimalString)
                && Objects.equals(invoiceId, other.invoiceId)
                && Objects.equals(withdrawalId, other.withdrawalId)
                && Objects.equals(externalOrderId, other.externalOrderId)
                && Objects.equals(paymentChannelId, other.paymentChannelId)
                && Objects.equals(hostedCheckoutUrl, other.hostedCheckoutUrl)
                && Objects.equals(paidLateAt, other.paidLateAt)
                && Objects.equals(completedAt, other.completedAt)
                && Objects.equals(rawPayloadJson, other.rawPayloadJson);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
                eventId,
                eventType,
                version,
                occurredAt,
                isTest,
                resourceId,
                status,
                currency,
                network,
                amountDecimalString,
                invoiceId,
                withdrawalId,
                externalOrderId,
                paymentChannelId,
                hostedCheckoutUrl,
                paidLateAt,
                completedAt,
                rawPayloadJson
        );
    }

    @Override
    public String toString() {
        return "VerifiedPaymosEvent[eventId=" + eventId
                + ", eventType=" + eventType
                + ", version=" + version
                + ", occurredAt=" + occurredAt
                + ", isTest=" + isTest
                + ", resourceId=" + resourceId
                + ", status=" + status
                + ", currency=" + currency
                + ", network=" + network
                + ", amount=" + amountDecimalString
                + ", paidLateAt=" + paidLateAt
                + ", completedAt=" + completedAt
                + "]";
    }
}
