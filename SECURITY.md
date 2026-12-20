# Security Policy

## Supported Versions

| Version | Supported |
| ------- | --------- |
| 1.0.x   | Yes       |

## Reporting a Vulnerability

Please report suspected security vulnerabilities privately to **security@paymos.io**. Do not open public GitHub issues for undisclosed vulnerabilities.

Include as much detail as possible (affected class, reproduction steps, and expected vs. observed behavior). We acknowledge security reports promptly and coordinate disclosure once a fix is verified.

## Security Architecture Notes

- **Secret isolation in Apache Beam pipelines:** `VerifyPaymosWebhooks` accepts `ValueProvider<String>` or a `Serializable` `PaymosSecretSupplier` for primary and optional rotated signing secrets. `populateDisplayData(...)` and `toString()` strictly emit `"****"` (or `"(not configured)"`) and never expose raw secrets or `ValueProvider` string representations to runner UIs, logs, or pipeline metadata.
- **Constant-time dual-secret webhook verification:** `PaymosWebhookVerifier` evaluates `MessageDigest.isEqual` across every `(secret, v1)` pair without early exit, enforces `t={unix},v1={64-lower-hex}` strictly on `X-Webhook-Signature` with forbidden header-alias rejection, bounds replay protection tolerance to `0..86400` seconds, and caps payload size to `<= 1 MiB`.
- **Strict RFC 8259 JSON & real Paymos domain invariants:** `PaymosJson` parses webhook bodies with zero third-party dependencies (`depth <= 32`, rejecting duplicate keys, `NaN`/`Infinity`, trailing content, and lone surrogates). `PaymosWebhookVerifier.validateDomainInvariants` enforces the 18 canonical Paymos events, 9 canonical wire invoice statuses, `invoice.paid_late` terminal `expired`/`underpaid` + `paid_late_at > 0` invariant, 13 deposit vs. 11 withdrawal/Payment Channel networks (rejecting deposit-only `NEAR`/`SUI` and chain IDs `-15`/`-21`), valid signed `chain_id` values (including negative `-239`/`-3`/`-2`/`-15`/`-21`), numeric `applied_fee_percent` (`0..100`), canonical string-only financial amounts (zero raw JSON floats), and strict Hosted Checkout URL allowlisting (`https://checkout.paymos.io/invoice/{id}` and `https://pay.paymos.io/i/{id}`) bound to `invoice_id`.
- **Dead-letter scrubbing & RFC 9457 Problem Details:** `PaymosDeadLetter` never stores raw unredacted payloads, signature headers, or secrets. Every dead-letter detail and RFC 9457 Problem Details JSON envelope is scrubbed with `PaymosRedactor` — a single-pass O(N) / O(1)-RAM Optional-CSI Shift-Or bitmask NFA covering Paymos credentials, auth headers, `v1=` signatures, multi-pass escape encodings, and ANSI/C1 control splices.
- **Live vs. Sandbox partition isolation:** Both `DeduplicatePaymosEvents` and `ReconcilePaymosInvoiceStates` key state by `(isTest ? "test" : "live") + ":" + id`, and `AggregatePaymosSettlements` groups by `isTest`, ensuring sandbox events never suppress, overwrite, or mix with production events.
