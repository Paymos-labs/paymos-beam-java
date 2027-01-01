# Changelog

All notable changes to `paymos-beam-java` will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [1.0.1] - 2027-01-01

- fix(plugins): normalize LF contract SHA-256 across 38 plugins and dynamic POM JAR versions in 8 Java CIs

## [1.0.0] - 2026-12-20

### Added

- **Apache Beam webhook verification (`io.paymos.beam.VerifyPaymosWebhooks`)**: `PTransform<PCollection<RawWebhookEnvelope>, PCollectionTuple>` splitting verified Paymos webhook events (`VERIFIED_EVENTS`) and scrubbed RFC 9457 dead letters (`DEAD_LETTERS`) with Beam `Counter` metrics, `ValueProvider<String>` / `PaymosSecretSupplier` dual-secret rotation support, masked `DisplayData` (`"****"`), constant-time HMAC-SHA256 verification, strict RFC 8259 JSON parsing, and full Paymos domain invariant enforcement (18 canonical events, 9 wire invoice statuses, `invoice.paid_late` terminal preservation + `paid_late_at > 0`, 13 deposit vs. 11 withdrawal/Payment Channel networks, signed `chain_id` values `-239`/`-3`/`-2`/`-15`/`-21`, numeric `applied_fee_percent`, string-only financial amounts, Hosted Checkout URL binding, and optional `live`/`sandbox` environment enforcement).
- **Partition-isolated deduplication (`io.paymos.beam.DeduplicatePaymosEvents`)**: Associative, commutative `Combine.perKey` deduplication keyed by `<live|test>:<event_id>` selecting the deterministic earliest `occurredAt` delivery without cross-environment interference.
- **Monotonic 9-state invoice reconciliation (`io.paymos.beam.ReconcilePaymosInvoiceStates`)**: Associative, commutative `Combine.perKey` reconciliation keyed by `<live|test>:<invoice_id>` enforcing Paymos's 9-state monotonic invoice transition graph while preserving terminal `expired`/`underpaid` states and write-once `paid_late_at` timestamps on `invoice.paid_late`.
- **Arbitrary-precision settlement aggregation (`io.paymos.beam.AggregatePaymosSettlements`)**: Exact `BigDecimal` `Combine.perKey` aggregation grouped by `(isTest, currency, assetClass, network, eventType)` preserving up to 18 decimal places and keeping the 4 stablecoins (`USDT`, `USDC`, `USD1`, `DAI`) strictly separate from gold-backed `XAUT` (6dp).
- **Deterministic Apache Beam `Coder` implementations**: Custom `AtomicCoder` codecs (`RawWebhookEnvelopeCoder`, `VerifiedPaymosEventCoder`, `PaymosDeadLetterCoder`, `ReconciledInvoiceStateCoder`, `SettlementKeyCoder`, `SettlementSummaryCoder`) avoiding Kryo/Java serialization overhead.
- **Zero-dependency core**: `org.apache.beam:beam-sdks-java-core` declared `<scope>provided</scope>`, single-pass O(N)/O(1)-RAM `PaymosRedactor`, strict RFC 8259 `PaymosJson`, `PaymosSigner`, `PaymosCheckoutUrl`, `PaymosCatalog`, and RFC 9457 `PaymosProblemDetails`.
- **Conformance & DirectRunner E2E test suite**: Byte-identical `contract.json` 20/20 vector verification, Wave 52/53 redactor torture and O(N) benchmarks, `DisplayData` secret-leak assertions, and real Apache Beam `DirectRunner` `TestPipeline` E2E tests verified on Temurin JDK 17 and JDK 21 with `-Xlint:all -Werror` and `-Xdoclint:all`.
