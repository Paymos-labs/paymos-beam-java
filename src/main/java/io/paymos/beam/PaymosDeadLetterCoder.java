package io.paymos.beam;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import org.apache.beam.sdk.coders.AtomicCoder;
import org.apache.beam.sdk.coders.CoderException;

/**
 * Deterministic, bounded Apache Beam {@link AtomicCoder} for {@link PaymosDeadLetter}.
 */
public final class PaymosDeadLetterCoder extends AtomicCoder<PaymosDeadLetter> {

    private static final long serialVersionUID = 1L;
    private static final PaymosDeadLetterCoder INSTANCE = new PaymosDeadLetterCoder();

    /** Creates a {@link PaymosDeadLetterCoder} instance. */
    public PaymosDeadLetterCoder() {
    }

    /**
     * Returns the shared singleton {@link PaymosDeadLetterCoder}.
     *
     * @return singleton coder instance
     */
    public static PaymosDeadLetterCoder of() {
        return INSTANCE;
    }

    @Override
    public void encode(PaymosDeadLetter value, OutputStream outStream) throws IOException {
        if (value == null) {
            throw new CoderException("Cannot encode a null PaymosDeadLetter.");
        }
        BoundedCoderSupport.writeString(value.reasonCode(), outStream, BoundedCoderSupport.MAX_TOKEN_BYTES);
        BoundedCoderSupport.writeVarInt(value.httpStatus(), outStream);
        BoundedCoderSupport.writeString(value.redactedDetail(), outStream, BoundedCoderSupport.MAX_DETAIL_BYTES);
        BoundedCoderSupport.writeNullableString(value.sourceId(), outStream, BoundedCoderSupport.MAX_TOKEN_BYTES);
        BoundedCoderSupport.writeVarLong(value.receivedAtEpochSeconds(), outStream);
        BoundedCoderSupport.writeString(value.bodySha256Hex(), outStream, BoundedCoderSupport.MAX_TOKEN_BYTES);
        BoundedCoderSupport.writeString(value.problemDetailsJson(), outStream, BoundedCoderSupport.MAX_PROBLEM_JSON_BYTES);
    }

    @Override
    public PaymosDeadLetter decode(InputStream inStream) throws IOException {
        String reasonCode = BoundedCoderSupport.readBoundedString(inStream, BoundedCoderSupport.MAX_TOKEN_BYTES);
        int httpStatus = BoundedCoderSupport.readVarInt(inStream);
        String redactedDetail = BoundedCoderSupport.readBoundedString(inStream, BoundedCoderSupport.MAX_DETAIL_BYTES);
        String sourceId = BoundedCoderSupport.readBoundedNullableString(inStream, BoundedCoderSupport.MAX_TOKEN_BYTES);
        long receivedAt = BoundedCoderSupport.readVarLong(inStream);
        String bodySha256Hex = BoundedCoderSupport.readBoundedString(inStream, BoundedCoderSupport.MAX_TOKEN_BYTES);
        String problemDetailsJson = BoundedCoderSupport.readBoundedString(inStream, BoundedCoderSupport.MAX_PROBLEM_JSON_BYTES);
        try {
            return new PaymosDeadLetter(
                    reasonCode,
                    httpStatus,
                    redactedDetail,
                    sourceId,
                    receivedAt,
                    bodySha256Hex,
                    problemDetailsJson
            );
        } catch (IllegalArgumentException ex) {
            throw new CoderException("Invalid decoded PaymosDeadLetter.", ex);
        }
    }
}
