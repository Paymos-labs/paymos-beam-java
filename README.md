# Paymos Extension for Apache Beam Java SDK (`paymos-beam-java`)

Official MIT-licensed Java 17/21 **Apache Beam 3rd-party Java SDK extension** (`io.paymos:paymos-beam-java`) for verifying, deduplicating, reconciling, and aggregating [Paymos](https://paymos.io/) custodial crypto payment webhook streams on any Apache Beam runner (DirectRunner, Google Cloud Dataflow, Apache Flink, Apache Spark).

`org.apache.beam:beam-sdks-java-core` is declared `<scope>provided</scope>` and the library ships with **zero third-party runtime dependencies**, so it integrates cleanly into your existing Apache Beam pipeline without Jackson, Netty, or Beam version conflicts.

[Paymos](https://paymos.io/) is a custodial crypto payment processor with unified double-entry merchant balances per asset (kept separately in the Paymos ledger) and self-serve onboarding with no KYC/KYB gating Sandbox or Production at sign-up. It accepts **4 stablecoins (`USDT`, `USDC`, `USD1`, `DAI`; 2 invoice decimal places)** and **gold-backed `XAUT` (6 invoice decimal places)** across **13 mainnet deposit networks** and **11 withdrawal / Payment Channel networks** (`NEAR` and `SUI` are deposit-only), with invoicing in **45 ISO 4217 fiat currencies** (`0`/`2`/`3` minor-unit decimal places) or supported crypto assets, a **1.0%** standard incoming processing fee (down to **0.3%** on request for high-volume merchants), and **0%** Paymos withdrawal commission (disclosed subsidised network fee only).

---

## Maven Installation

Add `io.paymos:paymos-beam-java` alongside your existing Apache Beam Java SDK dependency:

```xml
<dependency>
    <groupId>io.paymos</groupId>
    <artifactId>paymos-beam-java</artifactId>
    <version>1.0.0</version>
</dependency>
```

---

## Pipeline Transforms

1. **`VerifyPaymosWebhooks`** (`PTransform<PCollection<RawWebhookEnvelope>, PCollectionTuple>`):
   - Evaluates constant-time `MessageDigest.isEqual` across all `(secret, v1)` pairs for `X-Webhook-Signature` (`t={unix},v1={64-lower-hex}[,v1=...]`) with dual-secret rotation (`primarySecret` + optional `previousSecret`), `ValueProvider<String>` / `PaymosSecretSupplier` runtime injection, bounded replay tolerance (`0..86400s`), `<= 1 MiB` payload ceiling, and optional `"live"` / `"sandbox"` environment enforcement ([Webhook Verification Docs](https://paymos.io/docs/webhooks/verify)).
   - Masks secrets as `"****"` in Apache Beam `DisplayData` and `toString()`.
   - Parses strict RFC 8259 JSON (`depth <= 32`, zero third-party JSON dependencies) and enforces Paymos Merchant API domain invariants: all 18 canonical webhook events, all 9 wire invoice statuses, `invoice.paid_late` preserving terminal `expired`/`underpaid` + `paid_late_at > 0`, 13 deposit vs. 11 withdrawal/Payment Channel networks (rejecting deposit-only `NEAR`/`SUI` and chain IDs `-15`/`-21`), valid signed `chain_id` values (including negative `-239`/`-3`/`-2`/`-15`/`-21`), numeric `applied_fee_percent` (`0..100`), canonical decimal strings on all financial amount fields (zero raw JSON floats), and strict Hosted Checkout URL allowlisting (`https://checkout.paymos.io/invoice/{id}` and `https://pay.paymos.io/i/{id}`) bound to `invoice_id`.
   - Splits outputs into `VerifyPaymosWebhooks.VERIFIED_EVENTS` (`VerifiedPaymosEvent`) and `VerifyPaymosWebhooks.DEAD_LETTERS` (`PaymosDeadLetter` — always scrubbed via single-pass O(N) `PaymosRedactor` with RFC 9457 Problem Details JSON and raw body SHA-256 digest only) while incrementing Apache Beam `Counter` metrics (`paymos.webhooks.verified`, `paymos.webhooks.rejected`, `paymos.webhooks.rejected.<reason>`).
2. **`DeduplicatePaymosEvents`** (`PTransform<PCollection<VerifiedPaymosEvent>, PCollection<VerifiedPaymosEvent>>`):
   - Deterministic `Combine.perKey` deduplication keyed by `<live|test>:<event_id>` so Sandbox events never suppress Production events, retaining the deterministic earliest `occurredAt` delivery.
3. **`ReconcilePaymosInvoiceStates`** (`PTransform<PCollection<VerifiedPaymosEvent>, PCollection<ReconciledInvoiceState>>`):
   - Associative, commutative `Combine.perKey` reconciliation keyed by `<live|test>:<invoice_id>` enforcing Paymos's exact 9-state monotonic invoice lifecycle (`awaiting_client` → `awaiting_payment` → `confirming` / `underpaid_waiting` → terminal `paid` / `paid_over` / `underpaid` / `expired` / `cancelled`) while preserving terminal `expired`/`underpaid` states and write-once `paid_late_at` timestamps on `invoice.paid_late`.
4. **`AggregatePaymosSettlements`** (`PTransform<PCollection<VerifiedPaymosEvent>, PCollection<KV<SettlementKey, SettlementSummary>>>`):
   - Arbitrary-precision `BigDecimal` `Combine.perKey` aggregation grouped by `(isTest, currency, assetClass, network, eventType)` — preserving up to 18 decimal places, never using IEEE-754 floats, and keeping the 4 stablecoins (`USDT`, `USDC`, `USD1`, `DAI`) strictly separate from gold-backed `XAUT` (6dp).

---

## Quickstart: Apache Beam Pipeline Example

```java
import io.paymos.beam.AggregatePaymosSettlements;
import io.paymos.beam.DeduplicatePaymosEvents;
import io.paymos.beam.PaymosDeadLetter;
import io.paymos.beam.RawWebhookEnvelope;
import io.paymos.beam.ReconcilePaymosInvoiceStates;
import io.paymos.beam.ReconciledInvoiceState;
import io.paymos.beam.SettlementKey;
import io.paymos.beam.SettlementSummary;
import io.paymos.beam.VerifiedPaymosEvent;
import io.paymos.beam.VerifyPaymosWebhooks;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionTuple;

Pipeline pipeline = Pipeline.create();

// 1. Ingest raw webhook deliveries (e.g., from Pub/Sub, Kafka, or Kinesis)
PCollection<RawWebhookEnvelope> rawDeliveries = /* read RawWebhookEnvelope stream */ null;

// 2. Verify signatures, enforce domain invariants, and split verified events vs. scrubbed DLQ
PCollectionTuple verifiedTuple = rawDeliveries.apply(
        "VerifyPaymosWebhooks",
        VerifyPaymosWebhooks.withSecretSupplier(() -> System.getenv("PAYMOS_WEBHOOK_SECRET"))
                .withPreviousSecretSupplier(() -> System.getenv("PAYMOS_PREVIOUS_WEBHOOK_SECRET"))
                .withToleranceSeconds(300L)
                .withExpectedEnvironment("live")
                .withMaxBodyBytes(256 * 1024)
);

PCollection<PaymosDeadLetter> deadLetters =
        verifiedTuple.get(VerifyPaymosWebhooks.DEAD_LETTERS);

// 3. Deduplicate deliveries isolated by <live|test>:<event_id>
PCollection<VerifiedPaymosEvent> uniqueEvents = verifiedTuple
        .get(VerifyPaymosWebhooks.VERIFIED_EVENTS)
        .apply("DeduplicateEvents", DeduplicatePaymosEvents.create());

// 4. Reconcile monotonic 9-state invoice lifecycle (preserving expired/underpaid + paid_late_at)
PCollection<ReconciledInvoiceState> invoiceStates = uniqueEvents
        .apply("ReconcileInvoices", ReconcilePaymosInvoiceStates.create());

// 5. Aggregate exact BigDecimal settlements by (isTest, currency, assetClass, network, eventType)
PCollection<KV<SettlementKey, SettlementSummary>> settlements = uniqueEvents
        .apply("AggregateSettlements", AggregatePaymosSettlements.onlySettledEvents());

pipeline.run().waitUntilFinish();
```

---

## Build & Verify

Requires **JDK 17+** (verified on Eclipse Temurin JDK 17 and JDK 21) and **Apache Maven 3.9+**:

```bash
mvn --batch-mode --no-transfer-progress clean verify
```

---

## Documentation Links

- [Paymos Homepage](https://paymos.io/)
- [API Overview](https://paymos.io/docs/overview)
- [Webhooks Guide](https://paymos.io/docs/webhooks)
- [Webhook Signature Verification](https://paymos.io/docs/webhooks/verify)
- [Supported Currencies & Networks](https://paymos.io/docs/supported-currencies)
- [Sandbox Testing Guide](https://paymos.io/docs/testing)
- [RFC 9457 Error Codes](https://paymos.io/docs/errors/codes)
- [Pricing](https://paymos.io/pricing)

## License

MIT License — see [LICENSE](LICENSE).
