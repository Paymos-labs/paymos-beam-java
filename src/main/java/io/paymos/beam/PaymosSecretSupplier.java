package io.paymos.beam;

import java.io.Serializable;

/**
 * Serializable supplier of a Paymos webhook signing secret ({@code whsec_*}) for Apache Beam workers.
 *
 * <p>Implementations may load signing secrets dynamically from a secret manager or worker environment
 * at runtime. Implementations MUST NOT include raw secret characters in {@link Object#toString()}.
 */
@FunctionalInterface
public interface PaymosSecretSupplier extends Serializable {

    /**
     * Resolves the Paymos {@code whsec_*} signing secret for the current worker.
     *
     * @return signing secret string, or {@code null} when unconfigured
     */
    String get();
}
