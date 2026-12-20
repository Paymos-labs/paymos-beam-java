package io.paymos.beam;

import java.util.Comparator;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.transforms.Combine;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.Values;
import org.apache.beam.sdk.transforms.WithKeys;
import org.apache.beam.sdk.values.PCollection;

/**
 * Apache Beam {@link PTransform} performing deterministic, environment-isolated deduplication of
 * {@link VerifiedPaymosEvent} deliveries keyed by {@code <live|test>:<event_id>}.
 *
 * <p>Paymos assigns a unique delivery identifier ({@code event_id}, {@code evt_*}) per webhook
 * delivery row and retries the same {@code event_id} on delivery failure or replay. Always apply
 * this transform upstream of {@link AggregatePaymosSettlements} and {@link ReconcilePaymosInvoiceStates}
 * so retried deliveries do not double-count monetary settlements or inflate event counts.
 *
 * <p>Properties:
 * <ul>
 *   <li>Live ({@code is_test=false}) and Sandbox ({@code is_test=true}) deliveries sharing the same
 *       {@code event_id} NEVER collide or suppress each other.</li>
 *   <li>Uses a strictly associative and commutative {@link Combine.BinaryCombineFn} whose total
 *       order compares every field of {@link VerifiedPaymosEvent} ({@code compareStrict(a, b) == 0}
 *       if and only if {@code a.equals(b)}), guaranteeing identical output across distributed worker
 *       merge trees in batch or windowed streaming.</li>
 * </ul>
 */
public final class DeduplicatePaymosEvents
        extends PTransform<PCollection<VerifiedPaymosEvent>, PCollection<VerifiedPaymosEvent>> {

    private static final long serialVersionUID = 1L;

    private DeduplicatePaymosEvents() {
    }

    /**
     * Creates a new {@link DeduplicatePaymosEvents} transform.
     *
     * @return immutable deduplication transform
     */
    public static DeduplicatePaymosEvents create() {
        return new DeduplicatePaymosEvents();
    }

    @Override
    public PCollection<VerifiedPaymosEvent> expand(PCollection<VerifiedPaymosEvent> input) {
        return input
                .apply(
                        "KeyByPartitionedEventId",
                        WithKeys.<String, VerifiedPaymosEvent>of(VerifiedPaymosEvent::eventDeduplicationKey)
                                .withKeyType(org.apache.beam.sdk.values.TypeDescriptors.strings())
                )
                .setCoder(KvCoder.of(StringUtf8Coder.of(), VerifiedPaymosEventCoder.of()))
                .apply("SelectEarliestDelivery", Combine.perKey(new EarliestEventCombineFn()))
                .setCoder(KvCoder.of(StringUtf8Coder.of(), VerifiedPaymosEventCoder.of()))
                .apply("DropDeduplicationKey", Values.create())
                .setCoder(VerifiedPaymosEventCoder.of());
    }

    static final class EarliestEventCombineFn
            extends Combine.BinaryCombineFn<VerifiedPaymosEvent> {

        private static final long serialVersionUID = 1L;

        private static final Comparator<String> NULLS_LAST_STRING =
                Comparator.nullsLast(Comparator.naturalOrder());
        private static final Comparator<Long> NULLS_LAST_LONG =
                Comparator.nullsLast(Comparator.naturalOrder());

        @Override
        public VerifiedPaymosEvent apply(VerifiedPaymosEvent left, VerifiedPaymosEvent right) {
            if (left == null) {
                return right;
            }
            if (right == null) {
                return left;
            }
            return compareStrict(left, right) <= 0 ? left : right;
        }

        static int compareStrict(VerifiedPaymosEvent a, VerifiedPaymosEvent b) {
            int cmp = Long.compare(a.occurredAt(), b.occurredAt());
            if (cmp != 0) {
                return cmp;
            }
            cmp = Boolean.compare(a.isTest(), b.isTest());
            if (cmp != 0) {
                return cmp;
            }
            cmp = a.eventId().compareTo(b.eventId());
            if (cmp != 0) {
                return cmp;
            }
            cmp = a.eventType().compareTo(b.eventType());
            if (cmp != 0) {
                return cmp;
            }
            cmp = Integer.compare(a.version(), b.version());
            if (cmp != 0) {
                return cmp;
            }
            cmp = a.resourceId().compareTo(b.resourceId());
            if (cmp != 0) {
                return cmp;
            }
            cmp = NULLS_LAST_STRING.compare(a.status(), b.status());
            if (cmp != 0) {
                return cmp;
            }
            cmp = NULLS_LAST_STRING.compare(a.currency(), b.currency());
            if (cmp != 0) {
                return cmp;
            }
            cmp = NULLS_LAST_STRING.compare(a.network(), b.network());
            if (cmp != 0) {
                return cmp;
            }
            cmp = NULLS_LAST_STRING.compare(a.amountDecimalString(), b.amountDecimalString());
            if (cmp != 0) {
                return cmp;
            }
            cmp = NULLS_LAST_STRING.compare(a.invoiceId(), b.invoiceId());
            if (cmp != 0) {
                return cmp;
            }
            cmp = NULLS_LAST_STRING.compare(a.withdrawalId(), b.withdrawalId());
            if (cmp != 0) {
                return cmp;
            }
            cmp = NULLS_LAST_STRING.compare(a.externalOrderId(), b.externalOrderId());
            if (cmp != 0) {
                return cmp;
            }
            cmp = NULLS_LAST_STRING.compare(a.paymentChannelId(), b.paymentChannelId());
            if (cmp != 0) {
                return cmp;
            }
            cmp = NULLS_LAST_STRING.compare(a.hostedCheckoutUrl(), b.hostedCheckoutUrl());
            if (cmp != 0) {
                return cmp;
            }
            cmp = NULLS_LAST_LONG.compare(a.paidLateAt(), b.paidLateAt());
            if (cmp != 0) {
                return cmp;
            }
            cmp = NULLS_LAST_LONG.compare(a.completedAt(), b.completedAt());
            if (cmp != 0) {
                return cmp;
            }
            return a.rawPayloadJson().compareTo(b.rawPayloadJson());
        }
    }
}
