package io.paymos.beam;

import java.io.Serializable;
import java.math.BigDecimal;
import java.util.Objects;
import org.apache.beam.sdk.coders.DefaultCoder;

/**
 * Immutable exact-precision settlement aggregation summary emitted by {@link AggregatePaymosSettlements}.
 *
 * <p>All monetary totals, minima, and maxima are strictly validated canonical non-negative
 * {@link BigDecimal} plain decimal strings preserving up to 18 decimal places — never IEEE-754
 * {@code double} or {@code float}.
 */
@DefaultCoder(SettlementSummaryCoder.class)
public final class SettlementSummary implements Serializable {

    private static final long serialVersionUID = 1L;

    /** Number of verified events aggregated into this summary. */
    private final long eventCount;
    /** Exact plain decimal string sum. */
    private final String totalAmountDecimal;
    /** Exact plain decimal string minimum amount. */
    private final String minAmountDecimal;
    /** Exact plain decimal string maximum amount. */
    private final String maxAmountDecimal;
    /** Earliest observed {@code occurred_at} Unix timestamp in seconds. */
    private final long firstOccurredAt;
    /** Latest observed {@code occurred_at} Unix timestamp in seconds. */
    private final long lastOccurredAt;

    /**
     * Constructs an immutable settlement summary.
     *
     * @param eventCount number of verified events aggregated into this bucket ({@code >= 1})
     * @param totalAmountDecimal exact canonical non-negative {@link BigDecimal} plain decimal sum
     * @param minAmountDecimal exact canonical non-negative {@link BigDecimal} plain decimal minimum
     * @param maxAmountDecimal exact canonical non-negative {@link BigDecimal} plain decimal maximum
     * @param firstOccurredAt earliest observed {@code occurred_at} Unix timestamp
     * @param lastOccurredAt latest observed {@code occurred_at} Unix timestamp
     */
    public SettlementSummary(
            long eventCount,
            String totalAmountDecimal,
            String minAmountDecimal,
            String maxAmountDecimal,
            long firstOccurredAt,
            long lastOccurredAt
    ) {
        if (eventCount < 1L) {
            throw new IllegalArgumentException("eventCount must be >= 1.");
        }
        Objects.requireNonNull(totalAmountDecimal, "totalAmountDecimal");
        Objects.requireNonNull(minAmountDecimal, "minAmountDecimal");
        Objects.requireNonNull(maxAmountDecimal, "maxAmountDecimal");
        if (!PaymosCatalog.isValidDecimalAmountString(totalAmountDecimal)) {
            throw new IllegalArgumentException("totalAmountDecimal must be a canonical non-negative decimal string.");
        }
        if (!PaymosCatalog.isValidDecimalAmountString(minAmountDecimal)) {
            throw new IllegalArgumentException("minAmountDecimal must be a canonical non-negative decimal string.");
        }
        if (!PaymosCatalog.isValidDecimalAmountString(maxAmountDecimal)) {
            throw new IllegalArgumentException("maxAmountDecimal must be a canonical non-negative decimal string.");
        }
        if (firstOccurredAt > lastOccurredAt) {
            throw new IllegalArgumentException("firstOccurredAt must be <= lastOccurredAt.");
        }
        this.eventCount = eventCount;
        this.totalAmountDecimal = totalAmountDecimal;
        this.minAmountDecimal = minAmountDecimal;
        this.maxAmountDecimal = maxAmountDecimal;
        this.firstOccurredAt = firstOccurredAt;
        this.lastOccurredAt = lastOccurredAt;
    }

    /**
     * Returns the count of verified events aggregated into this summary.
     *
     * @return aggregated event count
     */
    public long eventCount() {
        return eventCount;
    }

    /**
     * Returns the exact plain decimal string sum (never scientific notation).
     *
     * @return plain decimal total amount string
     */
    public String totalAmountDecimal() {
        return totalAmountDecimal;
    }

    /**
     * Returns the exact arbitrary-precision {@link BigDecimal} sum.
     *
     * @return exact {@link BigDecimal} total
     */
    public BigDecimal totalAmount() {
        return new BigDecimal(totalAmountDecimal);
    }

    /**
     * Returns the exact plain decimal string minimum event amount.
     *
     * @return plain decimal minimum amount string
     */
    public String minAmountDecimal() {
        return minAmountDecimal;
    }

    /**
     * Returns the exact arbitrary-precision {@link BigDecimal} minimum event amount.
     *
     * @return exact {@link BigDecimal} minimum
     */
    public BigDecimal minAmount() {
        return new BigDecimal(minAmountDecimal);
    }

    /**
     * Returns the exact plain decimal string maximum event amount.
     *
     * @return plain decimal maximum amount string
     */
    public String maxAmountDecimal() {
        return maxAmountDecimal;
    }

    /**
     * Returns the exact arbitrary-precision {@link BigDecimal} maximum event amount.
     *
     * @return exact {@link BigDecimal} maximum
     */
    public BigDecimal maxAmount() {
        return new BigDecimal(maxAmountDecimal);
    }

    /**
     * Returns the earliest observed {@code occurred_at} Unix timestamp in this bucket.
     *
     * @return earliest Unix timestamp
     */
    public long firstOccurredAt() {
        return firstOccurredAt;
    }

    /**
     * Returns the latest observed {@code occurred_at} Unix timestamp in this bucket.
     *
     * @return latest Unix timestamp
     */
    public long lastOccurredAt() {
        return lastOccurredAt;
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (!(obj instanceof SettlementSummary other)) {
            return false;
        }
        return eventCount == other.eventCount
                && firstOccurredAt == other.firstOccurredAt
                && lastOccurredAt == other.lastOccurredAt
                && Objects.equals(totalAmountDecimal, other.totalAmountDecimal)
                && Objects.equals(minAmountDecimal, other.minAmountDecimal)
                && Objects.equals(maxAmountDecimal, other.maxAmountDecimal);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
                eventCount,
                totalAmountDecimal,
                minAmountDecimal,
                maxAmountDecimal,
                firstOccurredAt,
                lastOccurredAt
        );
    }

    @Override
    public String toString() {
        return "SettlementSummary[eventCount=" + eventCount
                + ", total=" + totalAmountDecimal
                + ", min=" + minAmountDecimal
                + ", max=" + maxAmountDecimal
                + ", firstOccurredAt=" + firstOccurredAt
                + ", lastOccurredAt=" + lastOccurredAt
                + "]";
    }
}
