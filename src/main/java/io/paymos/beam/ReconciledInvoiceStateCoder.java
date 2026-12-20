package io.paymos.beam;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import org.apache.beam.sdk.coders.AtomicCoder;
import org.apache.beam.sdk.coders.CoderException;

/**
 * Deterministic, bounded Apache Beam {@link AtomicCoder} for {@link ReconciledInvoiceState}.
 */
public final class ReconciledInvoiceStateCoder extends AtomicCoder<ReconciledInvoiceState> {

    private static final long serialVersionUID = 1L;
    private static final ReconciledInvoiceStateCoder INSTANCE = new ReconciledInvoiceStateCoder();

    /** Creates a {@link ReconciledInvoiceStateCoder} instance. */
    public ReconciledInvoiceStateCoder() {
    }

    /**
     * Returns the shared singleton {@link ReconciledInvoiceStateCoder}.
     *
     * @return singleton coder instance
     */
    public static ReconciledInvoiceStateCoder of() {
        return INSTANCE;
    }

    @Override
    public void encode(ReconciledInvoiceState value, OutputStream outStream) throws IOException {
        if (value == null) {
            throw new CoderException("Cannot encode a null ReconciledInvoiceState.");
        }
        BoundedCoderSupport.writeString(value.partitionKey(), outStream, BoundedCoderSupport.MAX_TOKEN_BYTES);
        BoundedCoderSupport.writeString(value.invoiceId(), outStream, BoundedCoderSupport.MAX_TOKEN_BYTES);
        BoundedCoderSupport.writeBoolean(value.isTest(), outStream);
        BoundedCoderSupport.writeString(value.status().wireValue(), outStream, BoundedCoderSupport.MAX_TOKEN_BYTES);
        BoundedCoderSupport.writeNullableLong(value.paidLateAt(), outStream);
        BoundedCoderSupport.writeNullableLong(value.completedAt(), outStream);
        BoundedCoderSupport.writeVarLong(value.firstOccurredAt(), outStream);
        BoundedCoderSupport.writeVarLong(value.lastOccurredAt(), outStream);
        BoundedCoderSupport.writeVarLong(value.eventCount(), outStream);
        BoundedCoderSupport.writeString(value.latestEventId(), outStream, BoundedCoderSupport.MAX_TOKEN_BYTES);
        BoundedCoderSupport.writeNullableString(value.currency(), outStream, BoundedCoderSupport.MAX_TOKEN_BYTES);
        BoundedCoderSupport.writeNullableString(value.network(), outStream, BoundedCoderSupport.MAX_TOKEN_BYTES);
        BoundedCoderSupport.writeNullableString(value.amountDecimalString(), outStream, BoundedCoderSupport.MAX_DECIMAL_BYTES);
        BoundedCoderSupport.writeNullableString(value.externalOrderId(), outStream, BoundedCoderSupport.MAX_HEADER_BYTES);
        BoundedCoderSupport.writeNullableString(value.hostedCheckoutUrl(), outStream, BoundedCoderSupport.MAX_URL_BYTES);
    }

    @Override
    public ReconciledInvoiceState decode(InputStream inStream) throws IOException {
        String partitionKey = BoundedCoderSupport.readBoundedString(inStream, BoundedCoderSupport.MAX_TOKEN_BYTES);
        String invoiceId = BoundedCoderSupport.readBoundedString(inStream, BoundedCoderSupport.MAX_TOKEN_BYTES);
        boolean isTest = BoundedCoderSupport.readBoolean(inStream);
        String statusWire = BoundedCoderSupport.readBoundedString(inStream, BoundedCoderSupport.MAX_TOKEN_BYTES);
        PaymosCatalog.InvoiceStatus status = PaymosCatalog.InvoiceStatus.fromWireValue(statusWire);
        if (status == null) {
            throw new CoderException("Unknown encoded InvoiceStatus: " + statusWire);
        }
        Long paidLateAt = BoundedCoderSupport.readNullableLong(inStream);
        Long completedAt = BoundedCoderSupport.readNullableLong(inStream);
        long firstOccurredAt = BoundedCoderSupport.readVarLong(inStream);
        long lastOccurredAt = BoundedCoderSupport.readVarLong(inStream);
        long eventCount = BoundedCoderSupport.readVarLong(inStream);
        String latestEventId = BoundedCoderSupport.readBoundedString(inStream, BoundedCoderSupport.MAX_TOKEN_BYTES);
        String currency = BoundedCoderSupport.readBoundedNullableString(inStream, BoundedCoderSupport.MAX_TOKEN_BYTES);
        String network = BoundedCoderSupport.readBoundedNullableString(inStream, BoundedCoderSupport.MAX_TOKEN_BYTES);
        String amountDecimalString = BoundedCoderSupport.readBoundedNullableString(inStream, BoundedCoderSupport.MAX_DECIMAL_BYTES);
        String externalOrderId = BoundedCoderSupport.readBoundedNullableString(inStream, BoundedCoderSupport.MAX_HEADER_BYTES);
        String hostedCheckoutUrl = BoundedCoderSupport.readBoundedNullableString(inStream, BoundedCoderSupport.MAX_URL_BYTES);
        try {
            return new ReconciledInvoiceState(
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
        } catch (IllegalArgumentException ex) {
            throw new CoderException("Invalid decoded ReconciledInvoiceState.", ex);
        }
    }
}
