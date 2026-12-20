package io.paymos.beam;

import java.io.Serializable;
import java.util.Locale;
import java.util.Objects;
import org.apache.beam.sdk.coders.DefaultCoder;

/**
 * Deterministic, immutable Apache Beam grouping key for {@link AggregatePaymosSettlements}:
 * {@code (isTest, currency, assetClass, network, eventType)}.
 *
 * <p>Strictly isolates:
 * <ul>
 *   <li>Live ({@code isTest=false}) vs. Sandbox ({@code isTest=true}) settlements.</li>
 *   <li>The 4 stablecoins ({@code USDT}, {@code USDC}, {@code USD1}, {@code DAI};
 *       {@code assetClass="stablecoin"}) vs. gold-backed {@code XAUT}
 *       ({@code assetClass="gold_backed"}, 6dp).</li>
 *   <li>Each blockchain network and canonical Paymos webhook event type.</li>
 * </ul>
 */
@DefaultCoder(SettlementKeyCoder.class)
public final class SettlementKey implements Serializable, Comparable<SettlementKey> {

    private static final long serialVersionUID = 1L;

    /** Fallback network label when an event carries no blockchain network (for example fiat-only creation). */
    public static final String UNSPECIFIED_NETWORK = "UNSPECIFIED";

    /** {@code true} for Sandbox settlements, {@code false} for Production settlements. */
    private final boolean isTest;
    /** Normalized uppercase currency or asset symbol. */
    private final String currency;
    /** Canonical asset class separating stablecoins from gold-backed {@code XAUT}. */
    private final String assetClass;
    /** Normalized uppercase blockchain network code (or {@value #UNSPECIFIED_NETWORK}). */
    private final String network;
    /** Canonical Paymos webhook event type. */
    private final String eventType;

    /**
     * Constructs an immutable settlement grouping key.
     *
     * @param isTest {@code true} for Sandbox, {@code false} for Production
     * @param currency currency or crypto asset symbol (normalized uppercase; no controls or unpaired surrogates)
     * @param network blockchain network wire code (normalized uppercase, or {@value #UNSPECIFIED_NETWORK} if null/blank)
     * @param eventType canonical Paymos webhook event type (no controls or unpaired surrogates)
     */
    public SettlementKey(boolean isTest, String currency, String network, String eventType) {
        Objects.requireNonNull(currency, "currency");
        Objects.requireNonNull(eventType, "eventType");
        if (PaymosRedactor.containsControlChar(currency) || PaymosRedactor.containsUnpairedSurrogate(currency)) {
            throw new IllegalArgumentException("currency must not contain control characters or unpaired surrogates.");
        }
        if (PaymosRedactor.containsControlChar(eventType) || PaymosRedactor.containsUnpairedSurrogate(eventType)) {
            throw new IllegalArgumentException("eventType must not contain control characters or unpaired surrogates.");
        }
        if (network != null
                && (PaymosRedactor.containsControlChar(network) || PaymosRedactor.containsUnpairedSurrogate(network))) {
            throw new IllegalArgumentException("network must not contain control characters or unpaired surrogates.");
        }
        String normCurrency = currency.trim().toUpperCase(Locale.ROOT);
        if (normCurrency.isEmpty()) {
            throw new IllegalArgumentException("currency must not be blank.");
        }
        String normEventType = eventType.trim();
        if (normEventType.isEmpty()) {
            throw new IllegalArgumentException("eventType must not be blank.");
        }
        String normNetwork = (network == null || network.isBlank())
                ? UNSPECIFIED_NETWORK
                : network.trim().toUpperCase(Locale.ROOT);
        this.isTest = isTest;
        this.currency = normCurrency;
        this.assetClass = PaymosCatalog.assetClassOf(normCurrency);
        this.network = normNetwork;
        this.eventType = normEventType;
    }

    /**
     * Returns {@code true} for Sandbox settlements, {@code false} for Production settlements.
     *
     * @return {@code true} for Sandbox
     */
    public boolean isTest() {
        return isTest;
    }

    /**
     * Returns the normalized uppercase currency or asset symbol.
     *
     * @return uppercase currency symbol
     */
    public String currency() {
        return currency;
    }

    /**
     * Returns the canonical asset class ({@code "stablecoin"}, {@code "gold_backed"}, {@code "fiat"}, or {@code "other"}).
     *
     * @return canonical asset class
     */
    public String assetClass() {
        return assetClass;
    }

    /**
     * Returns the normalized uppercase blockchain network wire code (or {@value #UNSPECIFIED_NETWORK}).
     *
     * @return uppercase network code
     */
    public String network() {
        return network;
    }

    /**
     * Returns the canonical Paymos webhook event type.
     *
     * @return canonical event type
     */
    public String eventType() {
        return eventType;
    }

    @Override
    public int compareTo(SettlementKey other) {
        int cmp = Boolean.compare(this.isTest, other.isTest);
        if (cmp != 0) {
            return cmp;
        }
        cmp = this.assetClass.compareTo(other.assetClass);
        if (cmp != 0) {
            return cmp;
        }
        cmp = this.currency.compareTo(other.currency);
        if (cmp != 0) {
            return cmp;
        }
        cmp = this.network.compareTo(other.network);
        if (cmp != 0) {
            return cmp;
        }
        return this.eventType.compareTo(other.eventType);
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (!(obj instanceof SettlementKey other)) {
            return false;
        }
        return isTest == other.isTest
                && Objects.equals(currency, other.currency)
                && Objects.equals(assetClass, other.assetClass)
                && Objects.equals(network, other.network)
                && Objects.equals(eventType, other.eventType);
    }

    @Override
    public int hashCode() {
        return Objects.hash(isTest, currency, assetClass, network, eventType);
    }

    @Override
    public String toString() {
        return "SettlementKey[env=" + (isTest ? "sandbox" : "live")
                + ", currency=" + currency
                + ", assetClass=" + assetClass
                + ", network=" + network
                + ", eventType=" + eventType
                + "]";
    }
}
