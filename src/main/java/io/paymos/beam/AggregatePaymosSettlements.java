package io.paymos.beam;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.Serializable;
import java.math.BigDecimal;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.Objects;
import java.util.Set;
import org.apache.beam.sdk.coders.AtomicCoder;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.CoderException;
import org.apache.beam.sdk.coders.CoderRegistry;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.transforms.Combine;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;

/**
 * Apache Beam {@link PTransform} aggregating verified Paymos settlement amounts with exact
 * arbitrary-precision {@link BigDecimal} arithmetic (never {@code double} or {@code float})
 * grouped by {@link SettlementKey} ({@code isTest, currency, assetClass, network, eventType}).
 *
 * <p><strong>Mandatory deduplication contract:</strong> Callers MUST apply
 * {@link DeduplicatePaymosEvents} upstream before {@link AggregatePaymosSettlements}. In Paymos
 * webhooks, {@code event_id} ({@code evt_*}) is the per-delivery identity preserved across webhook
 * retries and replays, whereas resource identifiers inside {@code data} ({@code inv_*},
 * {@code wdr_*}, {@code pcd_*}) represent the underlying business entity across lifecycle states.
 * Aggregating raw un-deduplicated deliveries directly will double-count retried deliveries.
 *
 * <p>Properties:
 * <ul>
 *   <li>Preserves up to 18 decimal places with zero floating-point drift.</li>
 *   <li>Keeps the 4 stablecoins ({@code USDT}, {@code USDC}, {@code USD1}, {@code DAI}) strictly
 *       separate from gold-backed {@code XAUT} (6dp).</li>
 *   <li>Isolates Production ({@code isTest=false}) and Sandbox ({@code isTest=true}) totals.</li>
 *   <li>Associative and commutative {@link Combine.CombineFn} safe for any distributed Beam runner.</li>
 * </ul>
 */
public final class AggregatePaymosSettlements
        extends PTransform<PCollection<VerifiedPaymosEvent>, PCollection<KV<SettlementKey, SettlementSummary>>> {

    private static final long serialVersionUID = 1L;

    /** Canonical settled monetary Paymos webhook event types used by {@link #onlySettledEvents()}. */
    public static final Set<String> SETTLED_EVENT_TYPES = Set.of(
            PaymosCatalog.WebhookEventType.INVOICE_PAID.wireValue(),
            PaymosCatalog.WebhookEventType.INVOICE_PAID_OVER.wireValue(),
            PaymosCatalog.WebhookEventType.WITHDRAWAL_COMPLETED.wireValue(),
            PaymosCatalog.WebhookEventType.PAYMENT_CHANNEL_DEPOSIT_CONFIRMED.wireValue()
    );

    /** Optional allowlist of canonical webhook event types to aggregate, or {@code null} for all. */
    private final LinkedHashSet<String> allowedEventTypes;

    private AggregatePaymosSettlements(Set<String> allowedEventTypes) {
        this.allowedEventTypes = allowedEventTypes == null ? null : new LinkedHashSet<>(allowedEventTypes);
    }

    /**
     * Creates an {@link AggregatePaymosSettlements} transform that aggregates all verified events
     * carrying a currency and canonical decimal amount, partitioned by {@link SettlementKey}.
     *
     * <p>Always apply {@link DeduplicatePaymosEvents} upstream before calling this transform so
     * retried deliveries with the same {@code event_id} ({@code evt_*}) are not double-counted;
     * for invoice lifecycle state across {@code inv_*} business identities, combine with
     * {@link ReconcilePaymosInvoiceStates}.
     *
     * @return immutable settlement aggregation transform
     */
    public static AggregatePaymosSettlements create() {
        return new AggregatePaymosSettlements(null);
    }

    /**
     * Creates an {@link AggregatePaymosSettlements} transform restricted to the 4 settled monetary
     * event types ({@code invoice.paid}, {@code invoice.paid_over}, {@code withdrawal.completed},
     * {@code payment_channel.deposit.confirmed}).
     *
     * <p>Always apply {@link DeduplicatePaymosEvents} upstream before calling this transform so
     * webhook delivery retries sharing the same {@code event_id} ({@code evt_*}) are never
     * double-counted across {@code inv_*}, {@code wdr_*}, or {@code pcd_*} resources.
     *
     * @return immutable settled-only aggregation transform
     */
    public static AggregatePaymosSettlements onlySettledEvents() {
        return new AggregatePaymosSettlements(SETTLED_EVENT_TYPES);
    }

    /**
     * Returns a copy restricted to a specific set of canonical Paymos webhook event types.
     *
     * @param eventTypes non-empty collection of canonical Paymos webhook event type strings
     * @return updated immutable transform
     */
    public AggregatePaymosSettlements withEventTypes(Collection<String> eventTypes) {
        Objects.requireNonNull(eventTypes, "eventTypes");
        if (eventTypes.isEmpty()) {
            throw new IllegalArgumentException("eventTypes must not be empty.");
        }
        Set<String> validated = new LinkedHashSet<>();
        for (String eventType : eventTypes) {
            if (!PaymosCatalog.isWebhookEventType(eventType)) {
                throw new IllegalArgumentException(
                        "Unsupported Paymos webhook event type: "
                                + PaymosRedactor.redactAndTruncate(String.valueOf(eventType), 64));
            }
            validated.add(eventType.trim());
        }
        return new AggregatePaymosSettlements(Collections.unmodifiableSet(validated));
    }

    @Override
    public PCollection<KV<SettlementKey, SettlementSummary>> expand(PCollection<VerifiedPaymosEvent> input) {
        return input
                .apply("ExtractSettlementAmounts", ParDo.of(new ExtractSettlementDoFn(allowedEventTypes)))
                .setCoder(KvCoder.of(SettlementKeyCoder.of(), SettlementAmountCoder.of()))
                .apply("AggregateBigDecimalSettlements", Combine.perKey(new SettlementCombineFn()))
                .setCoder(KvCoder.of(SettlementKeyCoder.of(), SettlementSummaryCoder.of()));
    }

    static final class SettlementAmount implements Serializable {
        private static final long serialVersionUID = 1L;

        final String amountDecimal;
        final long occurredAt;

        SettlementAmount(String amountDecimal, long occurredAt) {
            this.amountDecimal = amountDecimal;
            this.occurredAt = occurredAt;
        }

        @Override
        public boolean equals(Object obj) {
            if (this == obj) {
                return true;
            }
            if (!(obj instanceof SettlementAmount other)) {
                return false;
            }
            return occurredAt == other.occurredAt
                    && Objects.equals(amountDecimal, other.amountDecimal);
        }

        @Override
        public int hashCode() {
            return Objects.hash(amountDecimal, occurredAt);
        }
    }

    static final class SettlementAmountCoder extends AtomicCoder<SettlementAmount> {
        private static final long serialVersionUID = 1L;
        private static final SettlementAmountCoder INSTANCE = new SettlementAmountCoder();

        static SettlementAmountCoder of() {
            return INSTANCE;
        }

        @Override
        public void encode(SettlementAmount value, OutputStream outStream) throws IOException {
            if (value == null) {
                throw new CoderException("Cannot encode null SettlementAmount.");
            }
            BoundedCoderSupport.writeString(value.amountDecimal, outStream, BoundedCoderSupport.MAX_DECIMAL_BYTES);
            BoundedCoderSupport.writeVarLong(value.occurredAt, outStream);
        }

        @Override
        public SettlementAmount decode(InputStream inStream) throws IOException {
            String amount = BoundedCoderSupport.readBoundedString(inStream, BoundedCoderSupport.MAX_DECIMAL_BYTES);
            if (!PaymosCatalog.isValidDecimalAmountString(amount)) {
                throw new CoderException("Decoded SettlementAmount is not a canonical non-negative decimal string.");
            }
            long occurredAt = BoundedCoderSupport.readVarLong(inStream);
            return new SettlementAmount(amount, occurredAt);
        }
    }

    private static final class ExtractSettlementDoFn
            extends DoFn<VerifiedPaymosEvent, KV<SettlementKey, SettlementAmount>> {

        private static final long serialVersionUID = 1L;
        /** Optional allowlist of canonical webhook event types to aggregate, or {@code null} for all. */
        private final LinkedHashSet<String> allowedEventTypes;

        ExtractSettlementDoFn(Set<String> allowedEventTypes) {
            this.allowedEventTypes = allowedEventTypes == null ? null : new LinkedHashSet<>(allowedEventTypes);
        }

        @ProcessElement
        public void processElement(ProcessContext context) {
            VerifiedPaymosEvent event = context.element();
            if (event == null || event.currency() == null || event.currency().isBlank()) {
                return;
            }
            if (allowedEventTypes != null && !allowedEventTypes.contains(event.eventType())) {
                return;
            }
            String rawAmount = event.amountDecimalString();
            if (rawAmount == null || !PaymosCatalog.isValidDecimalAmountString(rawAmount)) {
                return;
            }
            SettlementKey key;
            try {
                key = new SettlementKey(
                        event.isTest(),
                        event.currency(),
                        event.network(),
                        event.eventType()
                );
            } catch (IllegalArgumentException ex) {
                return;
            }
            context.output(KV.of(key, new SettlementAmount(rawAmount, event.occurredAt())));
        }
    }

    static final class SettlementAccum implements Serializable {
        private static final long serialVersionUID = 1L;

        boolean present;
        long eventCount;
        BigDecimal total;
        BigDecimal min;
        BigDecimal max;
        long firstOccurredAt;
        long lastOccurredAt;

        SettlementAccum() {
            this.present = false;
        }

        SettlementAccum(
                boolean present,
                long eventCount,
                BigDecimal total,
                BigDecimal min,
                BigDecimal max,
                long firstOccurredAt,
                long lastOccurredAt
        ) {
            this.present = present;
            this.eventCount = eventCount;
            this.total = total;
            this.min = min;
            this.max = max;
            this.firstOccurredAt = firstOccurredAt;
            this.lastOccurredAt = lastOccurredAt;
        }

        void add(BigDecimal amount, long occurredAt) {
            if (!present) {
                present = true;
                eventCount = 1L;
                total = amount;
                min = amount;
                max = amount;
                firstOccurredAt = occurredAt;
                lastOccurredAt = occurredAt;
                return;
            }
            eventCount += 1L;
            total = total.add(amount);
            min = pickMinDeterministic(min, amount);
            max = pickMaxDeterministic(max, amount);
            firstOccurredAt = Math.min(firstOccurredAt, occurredAt);
            lastOccurredAt = Math.max(lastOccurredAt, occurredAt);
        }

        void mergeFrom(SettlementAccum other) {
            if (other == null || !other.present) {
                return;
            }
            if (!present) {
                present = true;
                eventCount = other.eventCount;
                total = other.total;
                min = other.min;
                max = other.max;
                firstOccurredAt = other.firstOccurredAt;
                lastOccurredAt = other.lastOccurredAt;
                return;
            }
            eventCount += other.eventCount;
            total = total.add(other.total);
            min = pickMinDeterministic(min, other.min);
            max = pickMaxDeterministic(max, other.max);
            firstOccurredAt = Math.min(firstOccurredAt, other.firstOccurredAt);
            lastOccurredAt = Math.max(lastOccurredAt, other.lastOccurredAt);
        }

        private static BigDecimal pickMinDeterministic(BigDecimal a, BigDecimal b) {
            int cmp = a.compareTo(b);
            if (cmp != 0) {
                return cmp < 0 ? a : b;
            }
            return a.scale() >= b.scale() ? a : b;
        }

        private static BigDecimal pickMaxDeterministic(BigDecimal a, BigDecimal b) {
            int cmp = a.compareTo(b);
            if (cmp != 0) {
                return cmp > 0 ? a : b;
            }
            return a.scale() >= b.scale() ? a : b;
        }

        SettlementSummary toOutput() {
            if (!present) {
                throw new IllegalStateException("Cannot extract SettlementSummary from an empty accumulator.");
            }
            return new SettlementSummary(
                    eventCount,
                    total.toPlainString(),
                    min.toPlainString(),
                    max.toPlainString(),
                    firstOccurredAt,
                    lastOccurredAt
            );
        }

        @Override
        public boolean equals(Object obj) {
            if (this == obj) {
                return true;
            }
            if (!(obj instanceof SettlementAccum other)) {
                return false;
            }
            return present == other.present
                    && eventCount == other.eventCount
                    && firstOccurredAt == other.firstOccurredAt
                    && lastOccurredAt == other.lastOccurredAt
                    && Objects.equals(total, other.total)
                    && Objects.equals(min, other.min)
                    && Objects.equals(max, other.max);
        }

        @Override
        public int hashCode() {
            return Objects.hash(present, eventCount, total, min, max, firstOccurredAt, lastOccurredAt);
        }
    }

    static final class SettlementAccumCoder extends AtomicCoder<SettlementAccum> {
        private static final long serialVersionUID = 1L;
        private static final SettlementAccumCoder INSTANCE = new SettlementAccumCoder();

        static SettlementAccumCoder of() {
            return INSTANCE;
        }

        @Override
        public void encode(SettlementAccum value, OutputStream outStream) throws IOException {
            if (value == null) {
                throw new CoderException("Cannot encode null SettlementAccum.");
            }
            BoundedCoderSupport.writeBoolean(value.present, outStream);
            if (!value.present) {
                return;
            }
            BoundedCoderSupport.writeVarLong(value.eventCount, outStream);
            BoundedCoderSupport.writeString(value.total.toPlainString(), outStream, BoundedCoderSupport.MAX_DECIMAL_BYTES);
            BoundedCoderSupport.writeString(value.min.toPlainString(), outStream, BoundedCoderSupport.MAX_DECIMAL_BYTES);
            BoundedCoderSupport.writeString(value.max.toPlainString(), outStream, BoundedCoderSupport.MAX_DECIMAL_BYTES);
            BoundedCoderSupport.writeVarLong(value.firstOccurredAt, outStream);
            BoundedCoderSupport.writeVarLong(value.lastOccurredAt, outStream);
        }

        @Override
        public SettlementAccum decode(InputStream inStream) throws IOException {
            if (!BoundedCoderSupport.readBoolean(inStream)) {
                return new SettlementAccum();
            }
            long eventCount = BoundedCoderSupport.readVarLong(inStream);
            if (eventCount < 1L) {
                throw new CoderException("Decoded SettlementAccum eventCount must be >= 1.");
            }
            String totalStr = BoundedCoderSupport.readBoundedString(inStream, BoundedCoderSupport.MAX_DECIMAL_BYTES);
            String minStr = BoundedCoderSupport.readBoundedString(inStream, BoundedCoderSupport.MAX_DECIMAL_BYTES);
            String maxStr = BoundedCoderSupport.readBoundedString(inStream, BoundedCoderSupport.MAX_DECIMAL_BYTES);
            if (!PaymosCatalog.isValidDecimalAmountString(totalStr)
                    || !PaymosCatalog.isValidDecimalAmountString(minStr)
                    || !PaymosCatalog.isValidDecimalAmountString(maxStr)) {
                throw new CoderException("Decoded SettlementAccum decimal string is invalid.");
            }
            long firstOccurredAt = BoundedCoderSupport.readVarLong(inStream);
            long lastOccurredAt = BoundedCoderSupport.readVarLong(inStream);
            if (firstOccurredAt > lastOccurredAt) {
                throw new CoderException("Decoded SettlementAccum firstOccurredAt exceeds lastOccurredAt.");
            }
            try {
                return new SettlementAccum(
                        true,
                        eventCount,
                        new BigDecimal(totalStr),
                        new BigDecimal(minStr),
                        new BigDecimal(maxStr),
                        firstOccurredAt,
                        lastOccurredAt
                );
            } catch (NumberFormatException ex) {
                throw new CoderException("Decoded SettlementAccum decimal failed BigDecimal parsing.", ex);
            }
        }
    }

    private static final class SettlementCombineFn
            extends Combine.CombineFn<SettlementAmount, SettlementAccum, SettlementSummary> {

        private static final long serialVersionUID = 1L;

        @Override
        public SettlementAccum createAccumulator() {
            return new SettlementAccum();
        }

        @Override
        public SettlementAccum addInput(SettlementAccum mutableAccumulator, SettlementAmount input) {
            if (input == null) {
                return mutableAccumulator;
            }
            mutableAccumulator.add(new BigDecimal(input.amountDecimal), input.occurredAt);
            return mutableAccumulator;
        }

        @Override
        public SettlementAccum mergeAccumulators(Iterable<SettlementAccum> accumulators) {
            SettlementAccum merged = new SettlementAccum();
            for (SettlementAccum acc : accumulators) {
                merged.mergeFrom(acc);
            }
            return merged;
        }

        @Override
        public SettlementSummary extractOutput(SettlementAccum accumulator) {
            return accumulator.toOutput();
        }

        @Override
        public Coder<SettlementAccum> getAccumulatorCoder(
                CoderRegistry registry,
                Coder<SettlementAmount> inputCoder
        ) {
            return SettlementAccumCoder.of();
        }

        @Override
        public Coder<SettlementSummary> getDefaultOutputCoder(
                CoderRegistry registry,
                Coder<SettlementAmount> inputCoder
        ) {
            return SettlementSummaryCoder.of();
        }
    }
}
