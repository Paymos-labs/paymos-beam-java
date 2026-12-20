package io.paymos.beam;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import org.apache.beam.sdk.coders.AtomicCoder;
import org.apache.beam.sdk.coders.CoderException;

/**
 * Deterministic, bounded Apache Beam {@link AtomicCoder} for {@link SettlementSummary}.
 */
public final class SettlementSummaryCoder extends AtomicCoder<SettlementSummary> {

    private static final long serialVersionUID = 1L;
    private static final SettlementSummaryCoder INSTANCE = new SettlementSummaryCoder();

    /** Creates a {@link SettlementSummaryCoder} instance. */
    public SettlementSummaryCoder() {
    }

    /**
     * Returns the shared singleton {@link SettlementSummaryCoder}.
     *
     * @return singleton coder instance
     */
    public static SettlementSummaryCoder of() {
        return INSTANCE;
    }

    @Override
    public void encode(SettlementSummary value, OutputStream outStream) throws IOException {
        if (value == null) {
            throw new CoderException("Cannot encode a null SettlementSummary.");
        }
        BoundedCoderSupport.writeVarLong(value.eventCount(), outStream);
        BoundedCoderSupport.writeString(value.totalAmountDecimal(), outStream, BoundedCoderSupport.MAX_DECIMAL_BYTES);
        BoundedCoderSupport.writeString(value.minAmountDecimal(), outStream, BoundedCoderSupport.MAX_DECIMAL_BYTES);
        BoundedCoderSupport.writeString(value.maxAmountDecimal(), outStream, BoundedCoderSupport.MAX_DECIMAL_BYTES);
        BoundedCoderSupport.writeVarLong(value.firstOccurredAt(), outStream);
        BoundedCoderSupport.writeVarLong(value.lastOccurredAt(), outStream);
    }

    @Override
    public SettlementSummary decode(InputStream inStream) throws IOException {
        long eventCount = BoundedCoderSupport.readVarLong(inStream);
        String total = BoundedCoderSupport.readBoundedString(inStream, BoundedCoderSupport.MAX_DECIMAL_BYTES);
        String min = BoundedCoderSupport.readBoundedString(inStream, BoundedCoderSupport.MAX_DECIMAL_BYTES);
        String max = BoundedCoderSupport.readBoundedString(inStream, BoundedCoderSupport.MAX_DECIMAL_BYTES);
        long firstOccurredAt = BoundedCoderSupport.readVarLong(inStream);
        long lastOccurredAt = BoundedCoderSupport.readVarLong(inStream);
        try {
            return new SettlementSummary(eventCount, total, min, max, firstOccurredAt, lastOccurredAt);
        } catch (IllegalArgumentException ex) {
            throw new CoderException("Invalid decoded SettlementSummary.", ex);
        }
    }
}
