/**
 * Apache Beam 3rd-party Java SDK extension for Paymos custodial crypto payment webhooks,
 * invoice reconciliation, and exact-precision settlement analytics ({@code https://api.paymos.io}).
 *
 * <p>Paymos is a custodial crypto payment processor with unified double-entry merchant balances
 * per asset (kept separately in the Paymos ledger) and self-serve onboarding with no KYC or KYB
 * gating Sandbox or Production at sign-up. It accepts 4 stablecoins ({@code USDT}, {@code USDC},
 * {@code USD1}, {@code DAI}; 2 invoice decimal places) and gold-backed {@code XAUT} (6 invoice
 * decimal places, strictly separate from stablecoins) across 13 mainnet deposit networks and
 * 11 withdrawal / Payment Channel networks ({@code NEAR} and {@code SUI} are deposit-only),
 * invoicing in 45 ISO 4217 fiat currencies or supported crypto assets.
 *
 * <p>Core Apache Beam {@link org.apache.beam.sdk.transforms.PTransform} pipeline stages:
 * <ul>
 *   <li>{@link io.paymos.beam.VerifyPaymosWebhooks}: Constant-time dual-secret
 *       {@code X-Webhook-Signature} verification, replay protection, strict RFC 8259 JSON parsing,
 *       Paymos domain-invariant validation, Beam {@code Counter} metrics, masked {@code DisplayData},
 *       and clean {@code PCollectionTuple} splitting into {@code VERIFIED_EVENTS} and scrubbed
 *       RFC 9457 {@code DEAD_LETTERS}.</li>
 *   <li>{@link io.paymos.beam.DeduplicatePaymosEvents}: Environment-isolated
 *       {@code <live|test>:<event_id>} deterministic deduplication via Beam {@code Combine.perKey}.</li>
 *   <li>{@link io.paymos.beam.ReconcilePaymosInvoiceStates}: Associative, commutative 9-state
 *       monotonic invoice lifecycle reconciliation preserving terminal {@code expired}/{@code underpaid}
 *       status and write-once {@code paid_late_at} timestamps on {@code invoice.paid_late}.</li>
 *   <li>{@link io.paymos.beam.AggregatePaymosSettlements}: Arbitrary-precision {@link java.math.BigDecimal}
 *       settlement aggregation grouped by {@code (isTest, currency, assetClass, network, eventType)}
 *       preserving up to 18 decimal places.</li>
 * </ul>
 */
package io.paymos.beam;
