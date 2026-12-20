package io.paymos.beam;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import org.apache.beam.sdk.coders.AtomicCoder;
import org.apache.beam.sdk.coders.CoderException;

/**
 * Deterministic, bounded Apache Beam {@link AtomicCoder} for {@link SettlementKey}, suitable for
 * {@code GroupByKey} and {@code Combine.perKey} keys on all Beam runners.
 */
public final class SettlementKeyCoder extends AtomicCoder<SettlementKey> {

    private static final long serialVersionUID = 1L;
    private static final SettlementKeyCoder INSTANCE = new SettlementKeyCoder();

    /** Creates a {@link SettlementKeyCoder} instance. */
    public SettlementKeyCoder() {
    }

    /**
     * Returns the shared singleton {@link SettlementKeyCoder}.
     *
     * @return singleton coder instance
     */
    public static SettlementKeyCoder of() {
        return INSTANCE;
    }

    @Override
    public void encode(SettlementKey value, OutputStream outStream) throws IOException {
        if (value == null) {
            throw new CoderException("Cannot encode a null SettlementKey.");
        }
        BoundedCoderSupport.writeBoolean(value.isTest(), outStream);
        BoundedCoderSupport.writeString(value.currency(), outStream, BoundedCoderSupport.MAX_TOKEN_BYTES);
        BoundedCoderSupport.writeString(value.network(), outStream, BoundedCoderSupport.MAX_TOKEN_BYTES);
        BoundedCoderSupport.writeString(value.eventType(), outStream, BoundedCoderSupport.MAX_TOKEN_BYTES);
    }

    @Override
    public SettlementKey decode(InputStream inStream) throws IOException {
        boolean isTest = BoundedCoderSupport.readBoolean(inStream);
        String currency = BoundedCoderSupport.readBoundedString(inStream, BoundedCoderSupport.MAX_TOKEN_BYTES);
        String network = BoundedCoderSupport.readBoundedString(inStream, BoundedCoderSupport.MAX_TOKEN_BYTES);
        String eventType = BoundedCoderSupport.readBoundedString(inStream, BoundedCoderSupport.MAX_TOKEN_BYTES);
        try {
            return new SettlementKey(isTest, currency, network, eventType);
        } catch (IllegalArgumentException ex) {
            throw new CoderException("Invalid decoded SettlementKey.", ex);
        }
    }
}
