package io.paymos.beam;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import org.apache.beam.sdk.coders.AtomicCoder;
import org.apache.beam.sdk.coders.CoderException;

/**
 * Deterministic, bounded Apache Beam {@link AtomicCoder} for {@link VerifiedPaymosEvent}.
 */
public final class VerifiedPaymosEventCoder extends AtomicCoder<VerifiedPaymosEvent> {

    private static final long serialVersionUID = 1L;
    private static final VerifiedPaymosEventCoder INSTANCE = new VerifiedPaymosEventCoder();

    /** Creates a {@link VerifiedPaymosEventCoder} instance. */
    public VerifiedPaymosEventCoder() {
    }

    /**
     * Returns the shared singleton {@link VerifiedPaymosEventCoder}.
     *
     * @return singleton coder instance
     */
    public static VerifiedPaymosEventCoder of() {
        return INSTANCE;
    }

    @Override
    public void encode(VerifiedPaymosEvent value, OutputStream outStream) throws IOException {
        if (value == null) {
            throw new CoderException("Cannot encode a null VerifiedPaymosEvent.");
        }
        BoundedCoderSupport.writeString(value.eventId(), outStream, BoundedCoderSupport.MAX_TOKEN_BYTES);
        BoundedCoderSupport.writeString(value.eventType(), outStream, BoundedCoderSupport.MAX_TOKEN_BYTES);
        BoundedCoderSupport.writeVarInt(value.version(), outStream);
        BoundedCoderSupport.writeVarLong(value.occurredAt(), outStream);
        BoundedCoderSupport.writeBoolean(value.isTest(), outStream);
        BoundedCoderSupport.writeString(value.resourceId(), outStream, BoundedCoderSupport.MAX_TOKEN_BYTES);
        BoundedCoderSupport.writeNullableString(value.status(), outStream, BoundedCoderSupport.MAX_TOKEN_BYTES);
        BoundedCoderSupport.writeNullableString(value.currency(), outStream, BoundedCoderSupport.MAX_TOKEN_BYTES);
        BoundedCoderSupport.writeNullableString(value.network(), outStream, BoundedCoderSupport.MAX_TOKEN_BYTES);
        BoundedCoderSupport.writeNullableString(value.amountDecimalString(), outStream, BoundedCoderSupport.MAX_DECIMAL_BYTES);
        BoundedCoderSupport.writeNullableString(value.invoiceId(), outStream, BoundedCoderSupport.MAX_TOKEN_BYTES);
        BoundedCoderSupport.writeNullableString(value.withdrawalId(), outStream, BoundedCoderSupport.MAX_TOKEN_BYTES);
        BoundedCoderSupport.writeNullableString(value.externalOrderId(), outStream, BoundedCoderSupport.MAX_HEADER_BYTES);
        BoundedCoderSupport.writeNullableString(value.paymentChannelId(), outStream, BoundedCoderSupport.MAX_TOKEN_BYTES);
        BoundedCoderSupport.writeNullableString(value.hostedCheckoutUrl(), outStream, BoundedCoderSupport.MAX_URL_BYTES);
        BoundedCoderSupport.writeNullableLong(value.paidLateAt(), outStream);
        BoundedCoderSupport.writeNullableLong(value.completedAt(), outStream);
        BoundedCoderSupport.writeString(value.rawPayloadJson(), outStream, BoundedCoderSupport.MAX_JSON_BYTES);
    }

    @Override
    public VerifiedPaymosEvent decode(InputStream inStream) throws IOException {
        String eventId = BoundedCoderSupport.readBoundedString(inStream, BoundedCoderSupport.MAX_TOKEN_BYTES);
        String eventType = BoundedCoderSupport.readBoundedString(inStream, BoundedCoderSupport.MAX_TOKEN_BYTES);
        int version = BoundedCoderSupport.readVarInt(inStream);
        long occurredAt = BoundedCoderSupport.readVarLong(inStream);
        boolean isTest = BoundedCoderSupport.readBoolean(inStream);
        String resourceId = BoundedCoderSupport.readBoundedString(inStream, BoundedCoderSupport.MAX_TOKEN_BYTES);
        String status = BoundedCoderSupport.readBoundedNullableString(inStream, BoundedCoderSupport.MAX_TOKEN_BYTES);
        String currency = BoundedCoderSupport.readBoundedNullableString(inStream, BoundedCoderSupport.MAX_TOKEN_BYTES);
        String network = BoundedCoderSupport.readBoundedNullableString(inStream, BoundedCoderSupport.MAX_TOKEN_BYTES);
        String amountDecimalString = BoundedCoderSupport.readBoundedNullableString(inStream, BoundedCoderSupport.MAX_DECIMAL_BYTES);
        String invoiceId = BoundedCoderSupport.readBoundedNullableString(inStream, BoundedCoderSupport.MAX_TOKEN_BYTES);
        String withdrawalId = BoundedCoderSupport.readBoundedNullableString(inStream, BoundedCoderSupport.MAX_TOKEN_BYTES);
        String externalOrderId = BoundedCoderSupport.readBoundedNullableString(inStream, BoundedCoderSupport.MAX_HEADER_BYTES);
        String paymentChannelId = BoundedCoderSupport.readBoundedNullableString(inStream, BoundedCoderSupport.MAX_TOKEN_BYTES);
        String hostedCheckoutUrl = BoundedCoderSupport.readBoundedNullableString(inStream, BoundedCoderSupport.MAX_URL_BYTES);
        Long paidLateAt = BoundedCoderSupport.readNullableLong(inStream);
        Long completedAt = BoundedCoderSupport.readNullableLong(inStream);
        String rawPayloadJson = BoundedCoderSupport.readBoundedString(inStream, BoundedCoderSupport.MAX_JSON_BYTES);
        try {
            return new VerifiedPaymosEvent(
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
        } catch (IllegalArgumentException ex) {
            throw new CoderException("Invalid decoded VerifiedPaymosEvent.", ex);
        }
    }
}
