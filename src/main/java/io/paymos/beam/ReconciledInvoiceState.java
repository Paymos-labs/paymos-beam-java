package io.paymos.beam;

import java.io.Serializable;
import java.math.BigDecimal;
import java.util.Objects;
import java.util.Optional;
import org.apache.beam.sdk.coders.DefaultCoder;

/**
 * Immutable Apache Beam state record produced by {@link ReconcilePaymosInvoiceStates}, capturing
 * the reconciled monotonic lifecycle state of a single Paymos invoice within its isolated
 * {@code <live|test>:<invoice_id>} partition.
 *
 * <p>Paymos {@code invoice.paid_late} semantics are preserved strictly: when a late payment
 * arrives after an invoice closed as {@code expired} or {@code underpaid}, {@link #status()}
 * remains {@link PaymosCatalog.InvoiceStatus#EXPIRED} or {@link PaymosCatalog.InvoiceStatus#UNDERPAID}
 * (never flipping to {@link PaymosCatalog.InvoiceStatus#PAID}), {@link #completedAt()} preserves the
 * original terminal completion timestamp, and {@link #paidLateAt()} records the write-once
 * late-payment Unix timestamp.
 */
@DefaultCoder(ReconciledInvoiceStateCoder.class)
public final class ReconciledInvoiceState implements Serializable {

    private static final long serialVersionUID = 1L;

    /** Environment-isolated partition key ({@code <live|test>:<invoice_id>}). */
    private final String partitionKey;
    /** Canonical {@code invoice_id}. */
    private final String invoiceId;
    /** {@code true} for Sandbox invoices, {@code false} for Production invoices. */
    private final boolean isTest;
    /** Reconciled monotonic {@link PaymosCatalog.InvoiceStatus}. */
    private final PaymosCatalog.InvoiceStatus status;
    /** Write-once late-payment Unix timestamp in seconds, or {@code null}. */
    private final Long paidLateAt;
    /** Write-once completion Unix timestamp in seconds, or {@code null}. */
    private final Long completedAt;
    /** Earliest observed {@code occurred_at} Unix timestamp in seconds. */
    private final long firstOccurredAt;
    /** Latest observed {@code occurred_at} Unix timestamp in seconds. */
    private final long lastOccurredAt;
    /** Count of merged invoice webhook events. */
    private final long eventCount;
    /** Event ID of the winning reconciled state record. */
    private final String latestEventId;
    /** Normalized currency symbol, or {@code null}. */
    private final String currency;
    /** Normalized blockchain network wire code, or {@code null}. */
    private final String network;
    /** Exact canonical decimal amount string, or {@code null}. */
    private final String amountDecimalString;
    /** Merchant external order reference, or {@code null}. */
    private final String externalOrderId;
    /** Allowlisted Hosted Checkout URL bound to {@code invoiceId}, or {@code null}. */
    private final String hostedCheckoutUrl;

    /**
     * Constructs an immutable reconciled invoice state snapshot without a {@code completedAt} timestamp.
     *
     * @param partitionKey environment-isolated key ({@code <live|test>:<invoice_id>})
     * @param invoiceId canonical {@code invoice_id}
     * @param isTest {@code true} for Sandbox, {@code false} for Production
     * @param status reconciled canonical {@link PaymosCatalog.InvoiceStatus}
     * @param paidLateAt write-once late-payment Unix timestamp when {@code invoice.paid_late} occurred, or {@code null}
     * @param firstOccurredAt earliest observed {@code occurred_at} Unix timestamp
     * @param lastOccurredAt latest observed {@code occurred_at} Unix timestamp
     * @param eventCount total merged invoice webhook events
     * @param latestEventId deterministic event identifier associated with the reconciled status
     * @param currency normalized settlement or order currency, or {@code null}
     * @param network normalized blockchain network wire code, or {@code null}
     * @param amountDecimalString exact canonical decimal amount string, or {@code null}
     * @param externalOrderId merchant external order reference, or {@code null}
     * @param hostedCheckoutUrl validated Hosted Checkout URL bound to {@code invoiceId}, or {@code null}
     */
    public ReconciledInvoiceState(
            String partitionKey,
            String invoiceId,
            boolean isTest,
            PaymosCatalog.InvoiceStatus status,
            Long paidLateAt,
            long firstOccurredAt,
            long lastOccurredAt,
            long eventCount,
            String latestEventId,
            String currency,
            String network,
            String amountDecimalString,
            String externalOrderId,
            String hostedCheckoutUrl
    ) {
        this(
                partitionKey,
                invoiceId,
                isTest,
                status,
                paidLateAt,
                null,
                firstOccurredAt,
                lastOccurredAt,
                eventCount,
                latestEventId,
                currency,
                network,
                amountDecimalString,
                externalOrderId,
                hostedCheckoutUrl
        );
    }

    /**
     * Constructs an immutable reconciled invoice state snapshot with full lifecycle timestamps.
     *
     * @param partitionKey environment-isolated key ({@code <live|test>:<invoice_id>})
     * @param invoiceId canonical {@code invoice_id}
     * @param isTest {@code true} for Sandbox, {@code false} for Production
     * @param status reconciled canonical {@link PaymosCatalog.InvoiceStatus}
     * @param paidLateAt write-once late-payment Unix timestamp when {@code invoice.paid_late} occurred, or {@code null}
     * @param completedAt write-once terminal completion Unix timestamp, or {@code null}
     * @param firstOccurredAt earliest observed {@code occurred_at} Unix timestamp
     * @param lastOccurredAt latest observed {@code occurred_at} Unix timestamp
     * @param eventCount total merged invoice webhook events
     * @param latestEventId deterministic event identifier associated with the reconciled status
     * @param currency normalized settlement or order currency, or {@code null}
     * @param network normalized blockchain network wire code, or {@code null}
     * @param amountDecimalString exact canonical non-negative decimal amount string, or {@code null}
     * @param externalOrderId merchant external order reference, or {@code null}
     * @param hostedCheckoutUrl validated Hosted Checkout URL bound to {@code invoiceId}, or {@code null}
     */
    public ReconciledInvoiceState(
            String partitionKey,
            String invoiceId,
            boolean isTest,
            PaymosCatalog.InvoiceStatus status,
            Long paidLateAt,
            Long completedAt,
            long firstOccurredAt,
            long lastOccurredAt,
            long eventCount,
            String latestEventId,
            String currency,
            String network,
            String amountDecimalString,
            String externalOrderId,
            String hostedCheckoutUrl
    ) {
        this.partitionKey = Objects.requireNonNull(partitionKey, "partitionKey");
        this.invoiceId = Objects.requireNonNull(invoiceId, "invoiceId");
        this.isTest = isTest;
        this.status = Objects.requireNonNull(status, "status");
        if (paidLateAt != null && (paidLateAt <= 0L || paidLateAt > PaymosCatalog.MAX_UNIX_TIMESTAMP)) {
            throw new IllegalArgumentException("paidLateAt must be null or a positive 1..12-digit Unix timestamp.");
        }
        if (completedAt != null && (completedAt <= 0L || completedAt > PaymosCatalog.MAX_UNIX_TIMESTAMP)) {
            throw new IllegalArgumentException("completedAt must be null or a positive 1..12-digit Unix timestamp.");
        }
        if (eventCount < 1L) {
            throw new IllegalArgumentException("eventCount must be >= 1.");
        }
        if (amountDecimalString != null && !PaymosCatalog.isValidDecimalAmountString(amountDecimalString)) {
            throw new IllegalArgumentException(
                    "amountDecimalString must be null or a canonical non-negative decimal string.");
        }
        this.paidLateAt = paidLateAt;
        this.completedAt = completedAt;
        this.firstOccurredAt = firstOccurredAt;
        this.lastOccurredAt = lastOccurredAt;
        this.eventCount = eventCount;
        this.latestEventId = Objects.requireNonNull(latestEventId, "latestEventId");
        this.currency = currency;
        this.network = network;
        this.amountDecimalString = amountDecimalString;
        this.externalOrderId = externalOrderId;
        this.hostedCheckoutUrl = hostedCheckoutUrl;
    }

    /**
     * Returns the environment-isolated partition key ({@code <live|test>:<invoice_id>}).
     *
     * @return partition key
     */
    public String partitionKey() {
        return partitionKey;
    }

    /**
     * Returns the canonical {@code invoice_id}.
     *
     * @return invoice ID
     */
    public String invoiceId() {
        return invoiceId;
    }

    /**
     * Returns {@code true} for Sandbox invoices, {@code false} for Production invoices.
     *
     * @return {@code true} for Sandbox
     */
    public boolean isTest() {
        return isTest;
    }

    /**
     * Returns the reconciled canonical {@link PaymosCatalog.InvoiceStatus}.
     *
     * @return reconciled invoice status
     */
    public PaymosCatalog.InvoiceStatus status() {
        return status;
    }

    /**
     * Returns {@code true} if the reconciled status is terminal.
     *
     * @return {@code true} when terminal
     */
    public boolean isTerminal() {
        return status.isTerminal();
    }

    /**
     * Returns {@code true} if the reconciled status is {@link PaymosCatalog.InvoiceStatus#PAID}
     * or {@link PaymosCatalog.InvoiceStatus#PAID_OVER}.
     *
     * @return {@code true} when paid on time
     */
    public boolean isPaid() {
        return status.isPaid();
    }

    /**
     * Returns {@code true} if an {@code invoice.paid_late} fact was recorded while preserving terminal
     * {@code expired} or {@code underpaid} status.
     *
     * @return {@code true} if paid late
     */
    public boolean isPaidLate() {
        return paidLateAt != null;
    }

    /**
     * Returns the write-once {@code paid_late_at} Unix timestamp in seconds, or {@code null}.
     *
     * @return late-payment timestamp or {@code null}
     */
    public Long paidLateAt() {
        return paidLateAt;
    }

    /**
     * Returns the write-once terminal completion Unix timestamp ({@code completed_at}) in seconds, or {@code null}.
     *
     * @return completion timestamp or {@code null}
     */
    public Long completedAt() {
        return completedAt;
    }

    /**
     * Returns the earliest observed event timestamp in Unix seconds.
     *
     * @return earliest {@code occurred_at}
     */
    public long firstOccurredAt() {
        return firstOccurredAt;
    }

    /**
     * Returns the latest observed event timestamp in Unix seconds.
     *
     * @return latest {@code occurred_at}
     */
    public long lastOccurredAt() {
        return lastOccurredAt;
    }

    /**
     * Returns the number of invoice webhook events merged into this state.
     *
     * @return merged event count
     */
    public long eventCount() {
        return eventCount;
    }

    /**
     * Returns the event ID of the winning reconciled state record.
     *
     * @return winning event ID
     */
    public String latestEventId() {
        return latestEventId;
    }

    /**
     * Returns the normalized currency symbol, or {@code null}.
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
     * Returns the exact canonical decimal amount string, or {@code null}.
     *
     * @return canonical decimal amount string or {@code null}
     */
    public String amountDecimalString() {
        return amountDecimalString;
    }

    /**
     * Parses {@link #amountDecimalString()} into an exact {@link BigDecimal}.
     *
     * @return exact {@link BigDecimal} or {@link Optional#empty()}
     */
    public Optional<BigDecimal> amountAsBigDecimal() {
        if (amountDecimalString == null || !PaymosCatalog.isValidDecimalAmountString(amountDecimalString)) {
            return Optional.empty();
        }
        return Optional.of(new BigDecimal(amountDecimalString));
    }

    /**
     * Returns the merchant external order reference, or {@code null}.
     *
     * @return external order ID or {@code null}
     */
    public String externalOrderId() {
        return externalOrderId;
    }

    /**
     * Returns the validated Hosted Checkout URL bound to {@code invoiceId}, or {@code null}.
     *
     * @return Hosted Checkout URL or {@code null}
     */
    public String hostedCheckoutUrl() {
        return hostedCheckoutUrl;
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (!(obj instanceof ReconciledInvoiceState other)) {
            return false;
        }
        return isTest == other.isTest
                && firstOccurredAt == other.firstOccurredAt
                && lastOccurredAt == other.lastOccurredAt
                && eventCount == other.eventCount
                && Objects.equals(partitionKey, other.partitionKey)
                && Objects.equals(invoiceId, other.invoiceId)
                && status == other.status
                && Objects.equals(paidLateAt, other.paidLateAt)
                && Objects.equals(completedAt, other.completedAt)
                && Objects.equals(latestEventId, other.latestEventId)
                && Objects.equals(currency, other.currency)
                && Objects.equals(network, other.network)
                && Objects.equals(amountDecimalString, other.amountDecimalString)
                && Objects.equals(externalOrderId, other.externalOrderId)
                && Objects.equals(hostedCheckoutUrl, other.hostedCheckoutUrl);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
                partitionKey,
                invoiceId,
                isTest,
                status,
                paidLateAt,
                completedAt,
                firstOccurredAt,
                lastOccurredAt,
                eventCount,
                latestEventId,
                currency,
                network,
                amountDecimalString,
                externalOrderId,
                hostedCheckoutUrl
        );
    }

    @Override
    public String toString() {
        return "ReconciledInvoiceState[partitionKey=" + partitionKey
                + ", status=" + status.wireValue()
                + ", terminal=" + status.isTerminal()
                + ", paid=" + status.isPaid()
                + ", paidLateAt=" + paidLateAt
                + ", completedAt=" + completedAt
                + ", eventCount=" + eventCount
                + ", currency=" + currency
                + ", network=" + network
                + ", amount=" + amountDecimalString
                + "]";
    }
}
