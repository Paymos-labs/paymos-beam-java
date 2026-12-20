package io.paymos.beam;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.Serializable;
import java.util.Objects;
import org.apache.beam.sdk.coders.AtomicCoder;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.CoderException;
import org.apache.beam.sdk.coders.CoderRegistry;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.transforms.Combine;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.Values;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;

/**
 * Apache Beam {@link PTransform} reconciling out-of-order {@code invoice.*} webhook events per
 * environment-isolated {@code <live|test>:<invoice_id>} key according to Paymos's exact 9-state
 * monotonic invoice lifecycle.
 *
 * <p><strong>Deduplication contract:</strong> Callers SHOULD apply {@link DeduplicatePaymosEvents}
 * upstream before {@link ReconcilePaymosInvoiceStates}. In Paymos webhooks, {@code event_id}
 * ({@code evt_*}) identifies an individual webhook delivery (stable across retries/replays of the
 * same delivery), whereas business resource IDs inside {@code data} ({@code inv_*}, {@code wdr_*},
 * {@code pcd_*}) identify the underlying entity across lifecycle transitions. Deduplicating on
 * {@code event_id} first ensures retried deliveries do not inflate
 * {@link ReconciledInvoiceState#eventCount()}.
 *
 * <p>Reconciliation invariants (strictly associative and commutative across distributed Beam workers):
 * <ul>
 *   <li>Higher monotonic lifecycle rank always wins:
 *       {@code awaiting_client (0) < awaiting_payment (1) < confirming/underpaid_waiting (2)
 *       < paid/paid_over/underpaid/expired/cancelled (3)}.</li>
 *   <li>Terminal states are immutable and never regress to open states. Among terminal observations,
 *       the earliest terminal decision wins under a strict total order.</li>
 *   <li>{@code completed_at} is preserved as a write-once earliest positive timestamp on terminal
 *       invoices (including {@code expired} and {@code underpaid}).</li>
 *   <li>{@code invoice.paid_late} preserves terminal {@code expired} or {@code underpaid} status
 *       (and {@code completed_at}) without ever flipping to {@code paid} or {@code paid_over},
 *       while recording the write-once earliest positive {@code paid_late_at} timestamp.</li>
 *   <li>Non-invoice events ({@code withdrawal.*} and {@code payment_channel.*}) are ignored cleanly.</li>
 * </ul>
 */
public final class ReconcilePaymosInvoiceStates
        extends PTransform<PCollection<VerifiedPaymosEvent>, PCollection<ReconciledInvoiceState>> {

    private static final long serialVersionUID = 1L;

    private ReconcilePaymosInvoiceStates() {
    }

    /**
     * Creates a new {@link ReconcilePaymosInvoiceStates} transform.
     *
     * <p>Apply {@link DeduplicatePaymosEvents} upstream so retried deliveries sharing the same
     * {@code event_id} do not inflate {@link ReconciledInvoiceState#eventCount()}.
     *
     * @return immutable invoice reconciliation transform
     */
    public static ReconcilePaymosInvoiceStates create() {
        return new ReconcilePaymosInvoiceStates();
    }

    @Override
    public PCollection<ReconciledInvoiceState> expand(PCollection<VerifiedPaymosEvent> input) {
        return input
                .apply("FilterAndKeyInvoiceEvents", ParDo.of(new KeyInvoiceEventsDoFn()))
                .setCoder(KvCoder.of(StringUtf8Coder.of(), VerifiedPaymosEventCoder.of()))
                .apply("ReconcileMonotonicInvoiceState", Combine.perKey(new ReconcileInvoiceCombineFn()))
                .setCoder(KvCoder.of(StringUtf8Coder.of(), ReconciledInvoiceStateCoder.of()))
                .apply("ExtractReconciledStates", Values.create())
                .setCoder(ReconciledInvoiceStateCoder.of());
    }

    private static final class KeyInvoiceEventsDoFn
            extends DoFn<VerifiedPaymosEvent, KV<String, VerifiedPaymosEvent>> {

        private static final long serialVersionUID = 1L;

        @ProcessElement
        public void processElement(ProcessContext context) {
            VerifiedPaymosEvent event = context.element();
            if (event == null || event.invoiceId() == null) {
                return;
            }
            PaymosCatalog.WebhookEventType type = event.parsedEventType();
            if (type == null || !"invoice".equals(type.category())) {
                return;
            }
            if (resolveInvoiceStatus(event) == null) {
                return;
            }
            context.output(KV.of(event.invoicePartitionKey(), event));
        }
    }

    static PaymosCatalog.InvoiceStatus resolveInvoiceStatus(VerifiedPaymosEvent event) {
        PaymosCatalog.InvoiceStatus parsed = event.parsedInvoiceStatus();
        if (parsed != null) {
            return parsed;
        }
        PaymosCatalog.WebhookEventType type = event.parsedEventType();
        if (type == null) {
            return null;
        }
        return switch (type) {
            case INVOICE_AWAITING_PAYMENT -> PaymosCatalog.InvoiceStatus.AWAITING_PAYMENT;
            case INVOICE_CONFIRMING -> PaymosCatalog.InvoiceStatus.CONFIRMING;
            case INVOICE_UNDERPAID_WAITING -> PaymosCatalog.InvoiceStatus.UNDERPAID_WAITING;
            case INVOICE_PAID -> PaymosCatalog.InvoiceStatus.PAID;
            case INVOICE_PAID_OVER -> PaymosCatalog.InvoiceStatus.PAID_OVER;
            case INVOICE_UNDERPAID -> PaymosCatalog.InvoiceStatus.UNDERPAID;
            case INVOICE_EXPIRED -> PaymosCatalog.InvoiceStatus.EXPIRED;
            case INVOICE_CANCELLED -> PaymosCatalog.InvoiceStatus.CANCELLED;
            default -> null;
        };
    }

    /**
     * Associative and commutative accumulator pairing each optional metadata attribute with its
     * observing {@code (occurredAt, eventId)} timestamp for order-independent reconciliation.
     */
    static final class InvoiceAccum implements Serializable {
        private static final long serialVersionUID = 1L;

        boolean present;
        String partitionKey;
        String invoiceId;
        boolean isTest;
        PaymosCatalog.InvoiceStatus status;
        long statusOccurredAt;
        String statusEventId;
        Long paidLateAt;
        Long completedAt;
        long firstOccurredAt;
        long lastOccurredAt;
        long eventCount;
        TaggedField currency;
        TaggedField network;
        TaggedField amount;
        TaggedField externalOrderId;
        TaggedField hostedCheckoutUrl;

        InvoiceAccum() {
            this.present = false;
        }

        InvoiceAccum(
                boolean present,
                String partitionKey,
                String invoiceId,
                boolean isTest,
                PaymosCatalog.InvoiceStatus status,
                long statusOccurredAt,
                String statusEventId,
                Long paidLateAt,
                Long completedAt,
                long firstOccurredAt,
                long lastOccurredAt,
                long eventCount,
                TaggedField currency,
                TaggedField network,
                TaggedField amount,
                TaggedField externalOrderId,
                TaggedField hostedCheckoutUrl
        ) {
            this.present = present;
            this.partitionKey = partitionKey;
            this.invoiceId = invoiceId;
            this.isTest = isTest;
            this.status = status;
            this.statusOccurredAt = statusOccurredAt;
            this.statusEventId = statusEventId;
            this.paidLateAt = paidLateAt;
            this.completedAt = completedAt;
            this.firstOccurredAt = firstOccurredAt;
            this.lastOccurredAt = lastOccurredAt;
            this.eventCount = eventCount;
            this.currency = currency;
            this.network = network;
            this.amount = amount;
            this.externalOrderId = externalOrderId;
            this.hostedCheckoutUrl = hostedCheckoutUrl;
        }

        static InvoiceAccum fromEvent(VerifiedPaymosEvent event) {
            PaymosCatalog.InvoiceStatus resolved = resolveInvoiceStatus(event);
            if (resolved == null) {
                return new InvoiceAccum();
            }
            Long paidLate = event.paidLateAt();
            if (paidLate != null && (paidLate <= 0L || paidLate > PaymosCatalog.MAX_UNIX_TIMESTAMP)) {
                paidLate = null;
            }
            Long completed = event.completedAt();
            if (completed != null && (completed <= 0L || completed > PaymosCatalog.MAX_UNIX_TIMESTAMP)) {
                completed = null;
            }
            long ts = event.occurredAt();
            String eid = event.eventId();
            return new InvoiceAccum(
                    true,
                    event.invoicePartitionKey(),
                    event.invoiceId(),
                    event.isTest(),
                    resolved,
                    ts,
                    eid,
                    paidLate,
                    completed,
                    ts,
                    ts,
                    1L,
                    TaggedField.ofNullable(event.currency(), ts, eid),
                    TaggedField.ofNullable(event.network(), ts, eid),
                    TaggedField.ofNullable(event.amountDecimalString(), ts, eid),
                    TaggedField.ofNullable(event.externalOrderId(), ts, eid),
                    TaggedField.ofNullable(event.hostedCheckoutUrl(), ts, eid)
            );
        }

        void mergeFrom(InvoiceAccum other) {
            if (other == null || !other.present) {
                return;
            }
            if (!this.present) {
                this.present = true;
                this.partitionKey = other.partitionKey;
                this.invoiceId = other.invoiceId;
                this.isTest = other.isTest;
                this.status = other.status;
                this.statusOccurredAt = other.statusOccurredAt;
                this.statusEventId = other.statusEventId;
                this.paidLateAt = other.paidLateAt;
                this.completedAt = other.completedAt;
                this.firstOccurredAt = other.firstOccurredAt;
                this.lastOccurredAt = other.lastOccurredAt;
                this.eventCount = other.eventCount;
                this.currency = other.currency;
                this.network = other.network;
                this.amount = other.amount;
                this.externalOrderId = other.externalOrderId;
                this.hostedCheckoutUrl = other.hostedCheckoutUrl;
                return;
            }

            if (compareStatusWinner(other.status, other.statusOccurredAt, other.statusEventId,
                    this.status, this.statusOccurredAt, this.statusEventId) > 0) {
                this.status = other.status;
                this.statusOccurredAt = other.statusOccurredAt;
                this.statusEventId = other.statusEventId;
            }

            // Write-once earliest positive paidLateAt and completedAt (strictly associative and commutative).
            if (other.paidLateAt != null) {
                this.paidLateAt = this.paidLateAt == null
                        ? other.paidLateAt
                        : Math.min(this.paidLateAt, other.paidLateAt);
            }
            if (other.completedAt != null) {
                this.completedAt = this.completedAt == null
                        ? other.completedAt
                        : Math.min(this.completedAt, other.completedAt);
            }

            this.firstOccurredAt = Math.min(this.firstOccurredAt, other.firstOccurredAt);
            this.lastOccurredAt = Math.max(this.lastOccurredAt, other.lastOccurredAt);
            this.eventCount += other.eventCount;

            this.currency = TaggedField.pickLatest(this.currency, other.currency);
            this.network = TaggedField.pickLatest(this.network, other.network);
            this.amount = TaggedField.pickLatest(this.amount, other.amount);
            this.externalOrderId = TaggedField.pickLatest(this.externalOrderId, other.externalOrderId);
            this.hostedCheckoutUrl = TaggedField.pickLatest(this.hostedCheckoutUrl, other.hostedCheckoutUrl);
        }

        static int compareStatusWinner(
                PaymosCatalog.InvoiceStatus s1, long t1, String e1,
                PaymosCatalog.InvoiceStatus s2, long t2, String e2
        ) {
            int rankCmp = Integer.compare(s1.lifecycleRank(), s2.lifecycleRank());
            if (rankCmp != 0) {
                return rankCmp;
            }
            if (s1.isTerminal()) {
                int timeCmp = Long.compare(t2, t1);
                if (timeCmp != 0) {
                    return timeCmp;
                }
                int wireCmp = s2.wireValue().compareTo(s1.wireValue());
                if (wireCmp != 0) {
                    return wireCmp;
                }
                return e2.compareTo(e1);
            }
            int timeCmp = Long.compare(t1, t2);
            if (timeCmp != 0) {
                return timeCmp;
            }
            int wireCmp = s1.wireValue().compareTo(s2.wireValue());
            if (wireCmp != 0) {
                return wireCmp;
            }
            return e1.compareTo(e2);
        }

        ReconciledInvoiceState toOutput() {
            if (!present) {
                throw new IllegalStateException("Cannot extract ReconciledInvoiceState from an empty accumulator.");
            }
            Long effectivePaidLateAt = (status == PaymosCatalog.InvoiceStatus.EXPIRED
                    || status == PaymosCatalog.InvoiceStatus.UNDERPAID)
                    ? paidLateAt
                    : null;
            Long effectiveCompletedAt = status.isTerminal() ? completedAt : null;
            return new ReconciledInvoiceState(
                    partitionKey,
                    invoiceId,
                    isTest,
                    status,
                    effectivePaidLateAt,
                    effectiveCompletedAt,
                    firstOccurredAt,
                    lastOccurredAt,
                    eventCount,
                    statusEventId,
                    currency != null ? currency.value : null,
                    network != null ? network.value : null,
                    amount != null ? amount.value : null,
                    externalOrderId != null ? externalOrderId.value : null,
                    hostedCheckoutUrl != null ? hostedCheckoutUrl.value : null
            );
        }

        @Override
        public boolean equals(Object obj) {
            if (this == obj) {
                return true;
            }
            if (!(obj instanceof InvoiceAccum other)) {
                return false;
            }
            return present == other.present
                    && isTest == other.isTest
                    && statusOccurredAt == other.statusOccurredAt
                    && firstOccurredAt == other.firstOccurredAt
                    && lastOccurredAt == other.lastOccurredAt
                    && eventCount == other.eventCount
                    && Objects.equals(partitionKey, other.partitionKey)
                    && Objects.equals(invoiceId, other.invoiceId)
                    && status == other.status
                    && Objects.equals(statusEventId, other.statusEventId)
                    && Objects.equals(paidLateAt, other.paidLateAt)
                    && Objects.equals(completedAt, other.completedAt)
                    && Objects.equals(currency, other.currency)
                    && Objects.equals(network, other.network)
                    && Objects.equals(amount, other.amount)
                    && Objects.equals(externalOrderId, other.externalOrderId)
                    && Objects.equals(hostedCheckoutUrl, other.hostedCheckoutUrl);
        }

        @Override
        public int hashCode() {
            return Objects.hash(
                    present, partitionKey, invoiceId, isTest, status, statusOccurredAt,
                    statusEventId, paidLateAt, completedAt, firstOccurredAt, lastOccurredAt,
                    eventCount, currency, network, amount, externalOrderId, hostedCheckoutUrl
            );
        }
    }

    static final class TaggedField implements Serializable {
        private static final long serialVersionUID = 1L;

        final String value;
        final long occurredAt;
        final String eventId;

        TaggedField(String value, long occurredAt, String eventId) {
            this.value = value;
            this.occurredAt = occurredAt;
            this.eventId = eventId;
        }

        static TaggedField ofNullable(String value, long occurredAt, String eventId) {
            return value == null || value.isBlank() ? null : new TaggedField(value, occurredAt, eventId);
        }

        static TaggedField pickLatest(TaggedField a, TaggedField b) {
            if (a == null) {
                return b;
            }
            if (b == null) {
                return a;
            }
            int cmp = Long.compare(a.occurredAt, b.occurredAt);
            if (cmp != 0) {
                return cmp > 0 ? a : b;
            }
            cmp = a.eventId.compareTo(b.eventId);
            if (cmp != 0) {
                return cmp > 0 ? a : b;
            }
            return a.value.compareTo(b.value) >= 0 ? a : b;
        }

        @Override
        public boolean equals(Object obj) {
            if (this == obj) {
                return true;
            }
            if (!(obj instanceof TaggedField other)) {
                return false;
            }
            return occurredAt == other.occurredAt
                    && Objects.equals(value, other.value)
                    && Objects.equals(eventId, other.eventId);
        }

        @Override
        public int hashCode() {
            return Objects.hash(value, occurredAt, eventId);
        }
    }

    static final class InvoiceAccumCoder extends AtomicCoder<InvoiceAccum> {
        private static final long serialVersionUID = 1L;
        private static final InvoiceAccumCoder INSTANCE = new InvoiceAccumCoder();

        static InvoiceAccumCoder of() {
            return INSTANCE;
        }

        @Override
        public void encode(InvoiceAccum value, OutputStream outStream) throws IOException {
            if (value == null) {
                throw new CoderException("Cannot encode null InvoiceAccum.");
            }
            BoundedCoderSupport.writeBoolean(value.present, outStream);
            if (!value.present) {
                return;
            }
            BoundedCoderSupport.writeString(value.partitionKey, outStream, BoundedCoderSupport.MAX_TOKEN_BYTES);
            BoundedCoderSupport.writeString(value.invoiceId, outStream, BoundedCoderSupport.MAX_TOKEN_BYTES);
            BoundedCoderSupport.writeBoolean(value.isTest, outStream);
            BoundedCoderSupport.writeString(value.status.wireValue(), outStream, BoundedCoderSupport.MAX_TOKEN_BYTES);
            BoundedCoderSupport.writeVarLong(value.statusOccurredAt, outStream);
            BoundedCoderSupport.writeString(value.statusEventId, outStream, BoundedCoderSupport.MAX_TOKEN_BYTES);
            BoundedCoderSupport.writeNullableLong(value.paidLateAt, outStream);
            BoundedCoderSupport.writeNullableLong(value.completedAt, outStream);
            BoundedCoderSupport.writeVarLong(value.firstOccurredAt, outStream);
            BoundedCoderSupport.writeVarLong(value.lastOccurredAt, outStream);
            BoundedCoderSupport.writeVarLong(value.eventCount, outStream);
            encodeTagged(value.currency, outStream, BoundedCoderSupport.MAX_TOKEN_BYTES);
            encodeTagged(value.network, outStream, BoundedCoderSupport.MAX_TOKEN_BYTES);
            encodeTagged(value.amount, outStream, BoundedCoderSupport.MAX_DECIMAL_BYTES);
            encodeTagged(value.externalOrderId, outStream, BoundedCoderSupport.MAX_HEADER_BYTES);
            encodeTagged(value.hostedCheckoutUrl, outStream, BoundedCoderSupport.MAX_URL_BYTES);
        }

        @Override
        public InvoiceAccum decode(InputStream inStream) throws IOException {
            boolean present = BoundedCoderSupport.readBoolean(inStream);
            if (!present) {
                return new InvoiceAccum();
            }
            String partitionKey = BoundedCoderSupport.readBoundedString(inStream, BoundedCoderSupport.MAX_TOKEN_BYTES);
            String invoiceId = BoundedCoderSupport.readBoundedString(inStream, BoundedCoderSupport.MAX_TOKEN_BYTES);
            boolean isTest = BoundedCoderSupport.readBoolean(inStream);
            String statusWire = BoundedCoderSupport.readBoundedString(inStream, BoundedCoderSupport.MAX_TOKEN_BYTES);
            PaymosCatalog.InvoiceStatus status = PaymosCatalog.InvoiceStatus.fromWireValue(statusWire);
            if (status == null) {
                throw new CoderException("Unknown encoded InvoiceStatus: " + statusWire);
            }
            long statusOccurredAt = BoundedCoderSupport.readVarLong(inStream);
            String statusEventId = BoundedCoderSupport.readBoundedString(inStream, BoundedCoderSupport.MAX_TOKEN_BYTES);
            Long paidLateAt = BoundedCoderSupport.readNullableLong(inStream);
            Long completedAt = BoundedCoderSupport.readNullableLong(inStream);
            long firstOccurredAt = BoundedCoderSupport.readVarLong(inStream);
            long lastOccurredAt = BoundedCoderSupport.readVarLong(inStream);
            long eventCount = BoundedCoderSupport.readVarLong(inStream);
            if (eventCount < 1L) {
                throw new CoderException("Decoded InvoiceAccum eventCount must be >= 1.");
            }
            TaggedField currency = decodeTagged(inStream, BoundedCoderSupport.MAX_TOKEN_BYTES);
            TaggedField network = decodeTagged(inStream, BoundedCoderSupport.MAX_TOKEN_BYTES);
            TaggedField amount = decodeTagged(inStream, BoundedCoderSupport.MAX_DECIMAL_BYTES);
            if (amount != null && !PaymosCatalog.isValidDecimalAmountString(amount.value)) {
                throw new CoderException("Decoded InvoiceAccum amount is not a canonical decimal string.");
            }
            TaggedField externalOrderId = decodeTagged(inStream, BoundedCoderSupport.MAX_HEADER_BYTES);
            TaggedField hostedCheckoutUrl = decodeTagged(inStream, BoundedCoderSupport.MAX_URL_BYTES);
            return new InvoiceAccum(
                    true, partitionKey, invoiceId, isTest, status, statusOccurredAt, statusEventId,
                    paidLateAt, completedAt, firstOccurredAt, lastOccurredAt, eventCount,
                    currency, network, amount, externalOrderId, hostedCheckoutUrl
            );
        }

        private static void encodeTagged(TaggedField field, OutputStream out, int maxValueBytes) throws IOException {
            BoundedCoderSupport.writeBoolean(field != null, out);
            if (field != null) {
                BoundedCoderSupport.writeString(field.value, out, maxValueBytes);
                BoundedCoderSupport.writeVarLong(field.occurredAt, out);
                BoundedCoderSupport.writeString(field.eventId, out, BoundedCoderSupport.MAX_TOKEN_BYTES);
            }
        }

        private static TaggedField decodeTagged(InputStream in, int maxValueBytes) throws IOException {
            if (!BoundedCoderSupport.readBoolean(in)) {
                return null;
            }
            String value = BoundedCoderSupport.readBoundedString(in, maxValueBytes);
            long occurredAt = BoundedCoderSupport.readVarLong(in);
            String eventId = BoundedCoderSupport.readBoundedString(in, BoundedCoderSupport.MAX_TOKEN_BYTES);
            return new TaggedField(value, occurredAt, eventId);
        }
    }

    private static final class ReconcileInvoiceCombineFn
            extends Combine.CombineFn<VerifiedPaymosEvent, InvoiceAccum, ReconciledInvoiceState> {

        private static final long serialVersionUID = 1L;

        @Override
        public InvoiceAccum createAccumulator() {
            return new InvoiceAccum();
        }

        @Override
        public InvoiceAccum addInput(InvoiceAccum mutableAccumulator, VerifiedPaymosEvent input) {
            if (input == null) {
                return mutableAccumulator;
            }
            mutableAccumulator.mergeFrom(InvoiceAccum.fromEvent(input));
            return mutableAccumulator;
        }

        @Override
        public InvoiceAccum mergeAccumulators(Iterable<InvoiceAccum> accumulators) {
            InvoiceAccum merged = new InvoiceAccum();
            for (InvoiceAccum acc : accumulators) {
                merged.mergeFrom(acc);
            }
            return merged;
        }

        @Override
        public ReconciledInvoiceState extractOutput(InvoiceAccum accumulator) {
            return accumulator.toOutput();
        }

        @Override
        public Coder<InvoiceAccum> getAccumulatorCoder(
                CoderRegistry registry,
                Coder<VerifiedPaymosEvent> inputCoder
        ) {
            return InvoiceAccumCoder.of();
        }

        @Override
        public Coder<ReconciledInvoiceState> getDefaultOutputCoder(
                CoderRegistry registry,
                Coder<VerifiedPaymosEvent> inputCoder
        ) {
            return ReconciledInvoiceStateCoder.of();
        }
    }
}
