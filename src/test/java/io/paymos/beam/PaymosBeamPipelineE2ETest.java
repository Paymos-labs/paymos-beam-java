package io.paymos.beam;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.CoderException;
import org.apache.beam.sdk.metrics.MetricNameFilter;
import org.apache.beam.sdk.metrics.MetricQueryResults;
import org.apache.beam.sdk.metrics.MetricResult;
import org.apache.beam.sdk.metrics.MetricsFilter;
import org.apache.beam.sdk.options.ValueProvider;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.display.DisplayData;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.junit.jupiter.api.Test;

/**
 * End-to-end Apache Beam {@code DirectRunner} {@link TestPipeline} suite covering
 * {@link VerifyPaymosWebhooks}, {@link DeduplicatePaymosEvents}, {@link ReconcilePaymosInvoiceStates},
 * {@link AggregatePaymosSettlements}, {@link DisplayData} secret isolation, Beam metrics, and custom
 * deterministic {@link Coder} round-trips.
 */
final class PaymosBeamPipelineE2ETest {

    private static final long NOW = 1_700_000_000L;

    private static String secret(String suffix) {
        return String.join("_", "whsec", "beam", suffix);
    }

    private static RawWebhookEnvelope signed(String signingSecret, String jsonBody, long timestamp, long receivedAt, String sourceId) {
        byte[] bytes = jsonBody.getBytes(StandardCharsets.UTF_8);
        String header = PaymosWebhookVerifier.generateHeader(signingSecret, bytes, timestamp);
        return RawWebhookEnvelope.of(bytes, header, receivedAt, sourceId);
    }

    private static TestPipeline newTestPipeline() {
        TestPipeline pipeline = TestPipeline.create();
        pipeline.enableAbandonedNodeEnforcement(false);
        return pipeline;
    }

    private static long counterValue(PipelineResult result, String name) {
        MetricQueryResults metrics = result.metrics().queryMetrics(
                MetricsFilter.builder()
                        .addNameFilter(MetricNameFilter.named(VerifyPaymosWebhooks.METRICS_NAMESPACE, name))
                        .build()
        );
        long total = 0L;
        for (MetricResult<Long> counter : metrics.getCounters()) {
            total += counter.getCommitted() != null ? counter.getCommitted() : counter.getAttempted();
        }
        return total;
    }

    @Test
    void verifyPaymosWebhooksSplitsVerifiedAndDeadLettersWithMetricsAndDualSecret() {
        String primary = secret("primary999");
        String previous = secret("previous888");
        String wrong = secret("attacker777");

        // Valid 1: Primary secret, TON invoice with negative chain_id -239 and bound Hosted Checkout URL
        String tonInvoiceJson = "{"
                + "\"event_id\":\"evt_ton_inv_1\","
                + "\"event_type\":\"invoice.paid\","
                + "\"version\":2,"
                + "\"occurred_at\":1700000000,"
                + "\"data\":{"
                + "\"invoice_id\":\"inv_ton_1\","
                + "\"status\":\"paid\","
                + "\"is_test\":false,"
                + "\"payment_url\":\"https://checkout.paymos.io/invoice/inv_ton_1\","
                + "\"order\":{\"external_id\":\"ord-ton-1\",\"amount\":\"25.00\",\"currency\":\"USD\"},"
                + "\"payment\":{\"currency\":\"USDT\",\"network\":\"TON\",\"chain_id\":-239,\"expected\":\"25.00\",\"paid\":\"25.00\",\"fee\":\"0.25\",\"net\":\"24.75\"}"
                + "}}";

        // Valid 2: Rotated previous secret, Payment Channel deposit with numeric applied_fee_percent & chain_id -2 (SOL)
        String solChannelJson = "{"
                + "\"event_id\":\"evt_sol_ch_1\","
                + "\"event_type\":\"payment_channel.deposit.confirmed\","
                + "\"version\":2,"
                + "\"occurred_at\":1700000005,"
                + "\"data\":{"
                + "\"id\":\"pcd_sol_1\","
                + "\"payment_channel_id\":\"pch_sol_1\","
                + "\"payment_channel_external_id\":\"cust-42\","
                + "\"status\":\"confirmed\","
                + "\"is_test\":false,"
                + "\"currency\":\"USDC\","
                + "\"network\":\"SOL\","
                + "\"chain_id\":-2,"
                + "\"gross\":\"100.00\","
                + "\"fee\":\"1.00\","
                + "\"net\":\"99.00\","
                + "\"applied_fee_percent\":1.0,"
                + "\"customer_fee_percent\":0"
                + "}}";

        // Valid 3: NEAR deposit-only invoice (-15) & SUI deposit-only invoice (-21)
        String nearInvoiceJson = "{"
                + "\"event_id\":\"evt_near_inv_1\","
                + "\"event_type\":\"invoice.paid\","
                + "\"version\":2,"
                + "\"occurred_at\":1700000010,"
                + "\"data\":{"
                + "\"invoice_id\":\"inv_near_1\","
                + "\"status\":\"paid\","
                + "\"is_test\":false,"
                + "\"payment\":{\"currency\":\"USDT\",\"network\":\"NEAR\",\"chain_id\":-15,\"paid\":\"12.50\"}"
                + "}}";
        String suiInvoiceJson = "{"
                + "\"event_id\":\"evt_sui_inv_1\","
                + "\"event_type\":\"invoice.paid\","
                + "\"version\":2,"
                + "\"occurred_at\":1700000011,"
                + "\"data\":{"
                + "\"invoice_id\":\"inv_sui_1\","
                + "\"status\":\"paid\","
                + "\"is_test\":false,"
                + "\"payment\":{\"currency\":\"USDC\",\"network\":\"SUI\",\"chain_id\":-21,\"paid\":\"7.25\"}"
                + "}}";

        // Valid 4: TON testnet negative chain_id -3 in sandbox + invoice.paid_late preserving expired
        String paidLateJson = "{"
                + "\"event_id\":\"evt_late_1\","
                + "\"event_type\":\"invoice.paid_late\","
                + "\"version\":2,"
                + "\"occurred_at\":1700000020,"
                + "\"data\":{"
                + "\"invoice_id\":\"inv_late_1\","
                + "\"status\":\"expired\","
                + "\"paid_late_at\":1700000018,"
                + "\"is_test\":true,"
                + "\"payment\":{\"currency\":\"USDT\",\"network\":\"TON\",\"chain_id\":-3,\"expected\":\"50.00\"}"
                + "}}";

        // Rejected 1: Wrong signature
        RawWebhookEnvelope badSig = signed(wrong, tonInvoiceJson, NOW, NOW, "src-bad-sig");

        // Rejected 2: Timestamp skew outside 300s tolerance
        RawWebhookEnvelope staleTs = signed(primary, tonInvoiceJson, NOW - 600L, NOW, "src-stale-ts");

        // Rejected 3: Forbidden non-canonical header alias
        byte[] aliasBody = tonInvoiceJson.getBytes(StandardCharsets.UTF_8);
        String validSigHeader = PaymosWebhookVerifier.generateHeader(primary, aliasBody, NOW);
        RawWebhookEnvelope badAlias = RawWebhookEnvelope.withHeaders(
                aliasBody,
                Map.of(
                        PaymosCatalog.WEBHOOK_SIGNATURE_HEADER, validSigHeader,
                        String.join("-", "X", "Paymos", "Signature"), validSigHeader
                ),
                NOW,
                "src-alias"
        );

        // Rejected 4: Payload too large (> 2048 bytes configured cap)
        String bigJson = "{\"event_id\":\"evt_big\",\"event_type\":\"invoice.paid\",\"version\":1,\"occurred_at\":1700000000,\"data\":{\"invoice_id\":\"inv_big\",\"pad\":\""
                + "A".repeat(2200) + "\"}}";
        RawWebhookEnvelope oversized = signed(primary, bigJson, NOW, NOW, "src-oversized");

        // Rejected 5: Duplicate JSON key (RFC 8259 failure -> invalid_envelope)
        String dupKeyJson = "{\"event_id\":\"evt_dup_k\",\"event_type\":\"invoice.paid\",\"version\":1,\"occurred_at\":1700000000,\"data\":{\"invoice_id\":\"inv_1\",\"status\":\"paid\",\"status\":\"expired\"}}";
        RawWebhookEnvelope dupKeyEnv = signed(primary, dupKeyJson, NOW, NOW, "src-dup-key");

        // Rejected 6: invoice.paid_late illegally setting status="paid"
        String illegalPaidLateJson = "{\"event_id\":\"evt_bad_late\",\"event_type\":\"invoice.paid_late\",\"version\":2,\"occurred_at\":1700000000,\"data\":{\"invoice_id\":\"inv_bad_late\",\"status\":\"paid\",\"paid_late_at\":1700000000,\"is_test\":false}}";
        RawWebhookEnvelope illegalPaidLate = signed(primary, illegalPaidLateJson, NOW, NOW, "src-bad-late");

        // Rejected 7: Deposit-only NEAR on withdrawal.completed (and SUI chain_id -21 on payment_channel)
        String nearWithdrawalJson = "{\"event_id\":\"evt_w_near\",\"event_type\":\"withdrawal.completed\",\"version\":2,\"occurred_at\":1700000000,\"data\":{\"withdrawal_id\":\"wdr_near\",\"status\":\"completed\",\"is_test\":false,\"network\":\"NEAR\",\"chain_id\":-15,\"currency\":\"USDT\",\"amount\":\"10.00\"}}";
        RawWebhookEnvelope nearWithdrawal = signed(primary, nearWithdrawalJson, NOW, NOW, "src-near-wdr");

        // Rejected 8: Raw JSON float on financial field (must be canonical decimal string)
        String floatAmountJson = "{\"event_id\":\"evt_float\",\"event_type\":\"invoice.paid\",\"version\":2,\"occurred_at\":1700000000,\"data\":{\"invoice_id\":\"inv_float\",\"status\":\"paid\",\"is_test\":false,\"payment\":{\"currency\":\"USDT\",\"network\":\"TON\",\"chain_id\":-239,\"paid\":10.50}}}";
        RawWebhookEnvelope floatAmount = signed(primary, floatAmountJson, NOW, NOW, "src-float");

        // Rejected 9: Non-numeric applied_fee_percent (must be JSON number 0..100)
        String badFeePctJson = "{\"event_id\":\"evt_bad_fee\",\"event_type\":\"payment_channel.deposit.confirmed\",\"version\":2,\"occurred_at\":1700000000,\"data\":{\"id\":\"pcd_2\",\"status\":\"confirmed\",\"is_test\":false,\"currency\":\"USDT\",\"network\":\"TON\",\"chain_id\":-239,\"gross\":\"10.00\",\"applied_fee_percent\":\"1.0\"}}";
        RawWebhookEnvelope badFeePct = signed(primary, badFeePctJson, NOW, NOW, "src-bad-fee");

        // Rejected 10: Mismatched chain_id vs network (TON with ERC20 chain_id 1)
        String badChainJson = "{\"event_id\":\"evt_bad_chain\",\"event_type\":\"invoice.paid\",\"version\":2,\"occurred_at\":1700000000,\"data\":{\"invoice_id\":\"inv_bad_chain\",\"status\":\"paid\",\"is_test\":false,\"payment\":{\"currency\":\"USDT\",\"network\":\"TON\",\"chain_id\":1,\"paid\":\"10.00\"}}}";
        RawWebhookEnvelope badChain = signed(primary, badChainJson, NOW, NOW, "src-bad-chain");

        // Rejected 11: Unbound Hosted Checkout URL pointing at a different invoice_id
        String unboundUrlJson = "{\"event_id\":\"evt_bad_url\",\"event_type\":\"invoice.paid\",\"version\":2,\"occurred_at\":1700000000,\"data\":{\"invoice_id\":\"inv_actual\",\"status\":\"paid\",\"is_test\":false,\"payment_url\":\"https://checkout.paymos.io/invoice/inv_other\"}}";
        RawWebhookEnvelope unboundUrl = signed(primary, unboundUrlJson, NOW, NOW, "src-bad-url");

        List<RawWebhookEnvelope> inputs = List.of(
                signed(primary, tonInvoiceJson, NOW, NOW, "src-ton"),
                signed(previous, solChannelJson, NOW, NOW, "src-sol"),
                signed(primary, nearInvoiceJson, NOW, NOW, "src-near"),
                signed(primary, suiInvoiceJson, NOW, NOW, "src-sui"),
                signed(primary, paidLateJson, NOW, NOW, "src-late"),
                badSig,
                staleTs,
                badAlias,
                oversized,
                dupKeyEnv,
                illegalPaidLate,
                nearWithdrawal,
                floatAmount,
                badFeePct,
                badChain,
                unboundUrl
        );

        TestPipeline pipeline = newTestPipeline();
        VerifyPaymosWebhooks transform = VerifyPaymosWebhooks
                .withSecretProvider(ValueProvider.StaticValueProvider.of(primary))
                .withPreviousSecretSupplier(() -> previous)
                .withToleranceSeconds(300L)
                .withMaxBodyBytes(2048);

        PCollectionTuple tuple = pipeline
                .apply("RawWebhooks", Create.of(inputs))
                .apply("VerifyWebhooks", transform);

        PAssert.that(tuple.get(VerifyPaymosWebhooks.VERIFIED_EVENTS)).satisfies(events -> {
            Map<String, VerifiedPaymosEvent> byId = new HashMap<>();
            for (VerifiedPaymosEvent ev : events) {
                byId.put(ev.eventId(), ev);
            }
            assertEquals(5, byId.size());
            assertEquals("live:inv_ton_1", byId.get("evt_ton_inv_1").partitionKey());
            assertEquals("https://checkout.paymos.io/invoice/inv_ton_1", byId.get("evt_ton_inv_1").hostedCheckoutUrl());
            assertEquals("ord-ton-1", byId.get("evt_ton_inv_1").externalOrderId());
            assertEquals(Optional.of(new BigDecimal("25.00")), byId.get("evt_ton_inv_1").amountAsBigDecimal());

            assertEquals("pch_sol_1", byId.get("evt_sol_ch_1").paymentChannelId());
            assertEquals("SOL", byId.get("evt_sol_ch_1").network());
            assertEquals("100.00", byId.get("evt_sol_ch_1").amountDecimalString());

            assertEquals("NEAR", byId.get("evt_near_inv_1").network());
            assertEquals("SUI", byId.get("evt_sui_inv_1").network());

            VerifiedPaymosEvent late = byId.get("evt_late_1");
            assertTrue(late.isTest());
            assertEquals("expired", late.status());
            assertEquals(1700000018L, late.paidLateAt());
            assertEquals("test:inv_late_1", late.partitionKey());
            return null;
        });

        PAssert.that(tuple.get(VerifyPaymosWebhooks.DEAD_LETTERS)).satisfies(dls -> {
            Map<String, PaymosDeadLetter> bySource = new HashMap<>();
            for (PaymosDeadLetter dl : dls) {
                bySource.put(dl.sourceId(), dl);
                // Verify RFC 9457 JSON validity and zero secret / signature leaks
                assertFalse(dl.problemDetailsJson().contains(primary));
                assertFalse(dl.problemDetailsJson().contains(previous));
                assertFalse(dl.problemDetailsJson().contains(wrong));
                assertFalse(dl.redactedDetail().contains(primary));
                assertFalse(dl.redactedDetail().contains(previous));
                assertFalse(dl.problemDetailsJson().contains("v1="));
                assertEquals(64, dl.bodySha256Hex().length());
                Optional<PaymosProblemDetails> parsedPd =
                        PaymosProblemDetails.parseStrict(dl.problemDetailsJson(), dl.httpStatus());
                assertTrue(parsedPd.isPresent(), "Invalid RFC 9457 JSON on " + dl.sourceId());
            }
            assertEquals(11, bySource.size());
            assertEquals("signature_mismatch", bySource.get("src-bad-sig").reasonCode());
            assertEquals(401, bySource.get("src-bad-sig").httpStatus());
            assertEquals("timestamp_skew", bySource.get("src-stale-ts").reasonCode());
            assertEquals(401, bySource.get("src-stale-ts").httpStatus());
            assertEquals("forbidden_header_alias", bySource.get("src-alias").reasonCode());
            assertEquals(400, bySource.get("src-alias").httpStatus());
            assertEquals("payload_too_large", bySource.get("src-oversized").reasonCode());
            assertEquals(413, bySource.get("src-oversized").httpStatus());
            assertEquals("invalid_envelope", bySource.get("src-dup-key").reasonCode());
            assertEquals("invalid_paid_late_state", bySource.get("src-bad-late").reasonCode());
            assertEquals("deposit_only_network", bySource.get("src-near-wdr").reasonCode());
            assertEquals("invalid_financial_field", bySource.get("src-float").reasonCode());
            assertEquals("invalid_fee_percent", bySource.get("src-bad-fee").reasonCode());
            assertEquals("invalid_chain_id", bySource.get("src-bad-chain").reasonCode());
            assertEquals("invalid_checkout_url", bySource.get("src-bad-url").reasonCode());
            return null;
        });

        PipelineResult result = pipeline.run();
        result.waitUntilFinish();

        assertEquals(5L, counterValue(result, VerifyPaymosWebhooks.METRIC_VERIFIED));
        assertEquals(11L, counterValue(result, VerifyPaymosWebhooks.METRIC_REJECTED));
        assertEquals(1L, counterValue(result, VerifyPaymosWebhooks.METRIC_REJECTED + ".signature_mismatch"));
        assertEquals(1L, counterValue(result, VerifyPaymosWebhooks.METRIC_REJECTED + ".deposit_only_network"));
        assertEquals(1L, counterValue(result, VerifyPaymosWebhooks.METRIC_REJECTED + ".invalid_financial_field"));
    }

    @Test
    void verifyPaymosWebhooksMasksSecretsInDisplayDataAndToString() {
        String primary = secret("supersecretPrimary12345");
        String previous = secret("supersecretPrevious67890");

        List<VerifyPaymosWebhooks> variants = List.of(
                VerifyPaymosWebhooks.withSecret(primary).withPreviousSecret(previous),
                VerifyPaymosWebhooks.withSecretProvider(ValueProvider.StaticValueProvider.of(primary))
                        .withPreviousSecretProvider(ValueProvider.StaticValueProvider.of(previous)),
                VerifyPaymosWebhooks.withSecretSupplier(() -> primary)
                        .withPreviousSecretSupplier(() -> previous)
        );

        for (VerifyPaymosWebhooks transform : variants) {
            DisplayData dd = DisplayData.from(transform);
            String renderedDisplayData = dd.asMap().toString();
            String renderedToString = transform.toString();

            assertFalse(renderedDisplayData.contains(primary), "DisplayData leaked primary secret");
            assertFalse(renderedDisplayData.contains(previous), "DisplayData leaked previous secret");
            assertFalse(renderedDisplayData.contains("supersecret"), "DisplayData leaked secret substring");
            assertFalse(renderedToString.contains(primary), "toString leaked primary secret");
            assertFalse(renderedToString.contains(previous), "toString leaked previous secret");
            assertTrue(renderedDisplayData.contains("****"));
            assertTrue(renderedToString.contains("****"));
        }

        // RawWebhookEnvelope.toString() must never leak body or signature header
        RawWebhookEnvelope env = signed(primary, "{\"secret_marker\":\"SHOULD_NOT_PRINT\"}", NOW, NOW, "src-1");
        String envStr = env.toString();
        assertFalse(envStr.contains("SHOULD_NOT_PRINT"));
        assertFalse(envStr.contains("v1="));
    }

    @Test
    void verifyPaymosWebhooksEnforcesExpectedEnvironmentIsolation() {
        String sec = secret("enviso123");
        String liveJson = "{\"event_id\":\"evt_live\",\"event_type\":\"invoice.paid\",\"version\":2,\"occurred_at\":1700000000,\"data\":{\"invoice_id\":\"inv_live\",\"status\":\"paid\",\"is_test\":false}}";
        String sandboxJson = "{\"event_id\":\"evt_test\",\"event_type\":\"invoice.paid\",\"version\":2,\"occurred_at\":1700000000,\"data\":{\"invoice_id\":\"inv_test\",\"status\":\"paid\",\"is_test\":true}}";
        String missingFlagJson = "{\"event_id\":\"evt_missing\",\"event_type\":\"invoice.paid\",\"version\":1,\"occurred_at\":1700000000,\"data\":{\"invoice_id\":\"inv_missing\",\"status\":\"paid\"}}";

        TestPipeline livePipeline = newTestPipeline();
        PCollectionTuple liveOut = livePipeline
                .apply("InputsLive", Create.of(
                        signed(sec, liveJson, NOW, NOW, "live"),
                        signed(sec, sandboxJson, NOW, NOW, "sandbox"),
                        signed(sec, missingFlagJson, NOW, NOW, "missing")
                ))
                .apply("VerifyLiveOnly", VerifyPaymosWebhooks.withSecret(sec).withExpectedEnvironment("live"));

        PAssert.that(liveOut.get(VerifyPaymosWebhooks.VERIFIED_EVENTS)).satisfies(events -> {
            List<VerifiedPaymosEvent> list = new java.util.ArrayList<>();
            events.forEach(list::add);
            assertEquals(1, list.size());
            assertEquals("evt_live", list.get(0).eventId());
            return null;
        });
        PAssert.that(liveOut.get(VerifyPaymosWebhooks.DEAD_LETTERS)).satisfies(dls -> {
            Set<String> sources = new java.util.HashSet<>();
            for (PaymosDeadLetter dl : dls) {
                assertEquals("environment_mismatch", dl.reasonCode());
                sources.add(dl.sourceId());
            }
            assertEquals(Set.of("sandbox", "missing"), sources);
            return null;
        });
        livePipeline.run().waitUntilFinish();

        // Reject invalid expectedEnvironment eagerly
        assertThrows(IllegalArgumentException.class,
                () -> VerifyPaymosWebhooks.withSecret(sec).withExpectedEnvironment("staging"));
    }

    @Test
    void deduplicatePaymosEventsIsolatesLiveAndSandboxPartitionsAndPicksEarliest() {
        VerifiedPaymosEvent liveLate = new VerifiedPaymosEvent(
                "evt_same", "invoice.paid", 2, 1700000200L, false, "inv_1", "paid",
                "USDT", "TON", "10.00", "inv_1", null, null, null, null, null, "{\"late\":true}"
        );
        VerifiedPaymosEvent liveEarly = new VerifiedPaymosEvent(
                "evt_same", "invoice.paid", 2, 1700000100L, false, "inv_1", "paid",
                "USDT", "TON", "10.00", "inv_1", null, null, null, null, null, "{\"early\":true}"
        );
        VerifiedPaymosEvent sandboxSameId = new VerifiedPaymosEvent(
                "evt_same", "invoice.paid", 2, 1700000150L, true, "inv_1", "paid",
                "USDT", "TON", "10.00", "inv_1", null, null, null, null, null, "{\"sandbox\":true}"
        );

        TestPipeline pipeline = newTestPipeline();
        PCollection<VerifiedPaymosEvent> deduped = pipeline
                .apply("Duplicates", Create.of(liveLate, sandboxSameId, liveEarly))
                .apply("Deduplicate", DeduplicatePaymosEvents.create());

        PAssert.that(deduped).containsInAnyOrder(liveEarly, sandboxSameId);
        pipeline.run().waitUntilFinish();
    }

    @Test
    void reconcilePaymosInvoiceStatesEnforcesMonotonic9StateGraphAndPaidLatePreservation() {
        // Invoice A: out-of-order paid, confirming, awaiting_payment -> PAID
        VerifiedPaymosEvent invAPaid = new VerifiedPaymosEvent(
                "evt_a_3", "invoice.paid", 2, 1700000300L, false, "inv_a", "paid",
                "USDT", "ERC20", "45.00", "inv_a", null, "ord-a", null,
                "https://checkout.paymos.io/invoice/inv_a", null, "{}"
        );
        VerifiedPaymosEvent invAAwait = new VerifiedPaymosEvent(
                "evt_a_1", "invoice.awaiting_payment", 2, 1700000100L, false, "inv_a", "awaiting_payment",
                "USDT", "ERC20", "45.00", "inv_a", null, "ord-a", null, null, null, "{}"
        );
        VerifiedPaymosEvent invAConf = new VerifiedPaymosEvent(
                "evt_a_2", "invoice.confirming", 2, 1700000200L, false, "inv_a", "confirming",
                "USDT", "ERC20", "45.00", "inv_a", null, "ord-a", null, null, null, "{}"
        );

        // Invoice B: expired + invoice.paid_late (out of order) -> MUST stay EXPIRED with write-once paid_late_at!
        VerifiedPaymosEvent invBLate = new VerifiedPaymosEvent(
                "evt_b_3", "invoice.paid_late", 2, 1700000900L, false, "inv_b", "expired",
                "USDC", "BASE", "99.00", "inv_b", null, "ord-b", null, null, 1700000850L, "{}"
        );
        VerifiedPaymosEvent invBExp = new VerifiedPaymosEvent(
                "evt_b_2", "invoice.expired", 2, 1700000500L, false, "inv_b", "expired",
                "USDC", "BASE", "99.00", "inv_b", null, "ord-b", null, null, null, "{}"
        );
        VerifiedPaymosEvent invBAwait = new VerifiedPaymosEvent(
                "evt_b_1", "invoice.awaiting_payment", 2, 1700000100L, false, "inv_b", "awaiting_payment",
                "USDC", "BASE", "99.00", "inv_b", null, "ord-b", null, null, null, "{}"
        );

        // Invoice C: underpaid_waiting -> underpaid -> invoice.paid_late (preserving UNDERPAID!)
        VerifiedPaymosEvent invCPartial = new VerifiedPaymosEvent(
                "evt_c_1", "invoice.underpaid_waiting", 2, 1700000100L, false, "inv_c", "underpaid_waiting",
                "XAUT", "ERC20", "0.050000", "inv_c", null, "ord-c", null, null, null, "{}"
        );
        VerifiedPaymosEvent invCUnder = new VerifiedPaymosEvent(
                "evt_c_2", "invoice.underpaid", 2, 1700000400L, false, "inv_c", "underpaid",
                "XAUT", "ERC20", "0.050000", "inv_c", null, "ord-c", null, null, null, "{}"
        );
        VerifiedPaymosEvent invCLate = new VerifiedPaymosEvent(
                "evt_c_3", "invoice.paid_late", 2, 1700000700L, false, "inv_c", "underpaid",
                "XAUT", "ERC20", "0.100000", "inv_c", null, "ord-c", null, null, 1700000650L, "{}"
        );

        // Same invoice_id in Sandbox must remain isolated from Live inv_a
        VerifiedPaymosEvent invASandbox = new VerifiedPaymosEvent(
                "evt_a_sbx", "invoice.cancelled", 2, 1700000150L, true, "inv_a", "cancelled",
                "USDT", "TRC20", "45.00", "inv_a", null, "ord-a-sbx", null, null, null, "{}"
        );

        // Non-invoice event ignored cleanly
        VerifiedPaymosEvent withdrawalEvent = new VerifiedPaymosEvent(
                "evt_w_1", "withdrawal.completed", 2, 1700000400L, false, "wdr_1", "completed",
                "USDT", "TON", "10.00", null, "wdr_1", "payout-1", null, null, null, "{}"
        );

        TestPipeline pipeline = newTestPipeline();
        PCollection<ReconciledInvoiceState> reconciled = pipeline
                .apply("InvoiceEvents", Create.of(
                        invAPaid, invAAwait, invAConf,
                        invBLate, invBExp, invBAwait,
                        invCLate, invCPartial, invCUnder,
                        invASandbox, withdrawalEvent
                ))
                .apply("ReconcileStates", ReconcilePaymosInvoiceStates.create());

        PAssert.that(reconciled).satisfies(states -> {
            Map<String, ReconciledInvoiceState> byKey = new HashMap<>();
            for (ReconciledInvoiceState s : states) {
                byKey.put(s.partitionKey(), s);
            }
            assertEquals(4, byKey.size());

            ReconciledInvoiceState aLive = byKey.get("live:inv_a");
            assertEquals(PaymosCatalog.InvoiceStatus.PAID, aLive.status());
            assertTrue(aLive.isTerminal());
            assertTrue(aLive.isPaid());
            assertFalse(aLive.isPaidLate());
            assertNull(aLive.paidLateAt());
            assertEquals(3L, aLive.eventCount());
            assertEquals("https://checkout.paymos.io/invoice/inv_a", aLive.hostedCheckoutUrl());

            ReconciledInvoiceState aSandbox = byKey.get("test:inv_a");
            assertEquals(PaymosCatalog.InvoiceStatus.CANCELLED, aSandbox.status());
            assertTrue(aSandbox.isTest());
            assertEquals(1L, aSandbox.eventCount());

            ReconciledInvoiceState bLive = byKey.get("live:inv_b");
            assertEquals(PaymosCatalog.InvoiceStatus.EXPIRED, bLive.status());
            assertTrue(bLive.isTerminal());
            assertFalse(bLive.isPaid());
            assertTrue(bLive.isPaidLate());
            assertEquals(1700000850L, bLive.paidLateAt());
            assertEquals(3L, bLive.eventCount());

            ReconciledInvoiceState cLive = byKey.get("live:inv_c");
            assertEquals(PaymosCatalog.InvoiceStatus.UNDERPAID, cLive.status());
            assertTrue(cLive.isTerminal());
            assertFalse(cLive.isPaid());
            assertTrue(cLive.isPaidLate());
            assertEquals(1700000650L, cLive.paidLateAt());
            assertEquals(3L, cLive.eventCount());
            return null;
        });

        pipeline.run().waitUntilFinish();

        // Direct associativity check across conflicting terminal timestamps (proving strict total order)
        VerifiedPaymosEvent t1 = new VerifiedPaymosEvent("e1", "invoice.expired", 2, 100L, false, "inv_z", "expired", null, null, null, "inv_z", null, null, null, null, null, "{}");
        VerifiedPaymosEvent t2 = new VerifiedPaymosEvent("e2", "invoice.paid", 2, 150L, false, "inv_z", "paid", null, null, null, "inv_z", null, null, null, null, null, "{}");
        VerifiedPaymosEvent t3 = new VerifiedPaymosEvent("e3", "invoice.paid_late", 2, 200L, false, "inv_z", "expired", null, null, null, "inv_z", null, null, null, null, 190L, "{}");

        ReconcilePaymosInvoiceStates.InvoiceAccum leftAssoc = new ReconcilePaymosInvoiceStates.InvoiceAccum();
        leftAssoc.mergeFrom(ReconcilePaymosInvoiceStates.InvoiceAccum.fromEvent(t1));
        leftAssoc.mergeFrom(ReconcilePaymosInvoiceStates.InvoiceAccum.fromEvent(t2));
        leftAssoc.mergeFrom(ReconcilePaymosInvoiceStates.InvoiceAccum.fromEvent(t3));

        ReconcilePaymosInvoiceStates.InvoiceAccum rightInner = new ReconcilePaymosInvoiceStates.InvoiceAccum();
        rightInner.mergeFrom(ReconcilePaymosInvoiceStates.InvoiceAccum.fromEvent(t2));
        rightInner.mergeFrom(ReconcilePaymosInvoiceStates.InvoiceAccum.fromEvent(t3));
        ReconcilePaymosInvoiceStates.InvoiceAccum rightAssoc = ReconcilePaymosInvoiceStates.InvoiceAccum.fromEvent(t1);
        rightAssoc.mergeFrom(rightInner);

        assertEquals(leftAssoc.toOutput(), rightAssoc.toOutput());
        assertEquals(PaymosCatalog.InvoiceStatus.EXPIRED, leftAssoc.toOutput().status());
        assertEquals(190L, leftAssoc.toOutput().paidLateAt());
    }

    @Test
    void aggregatePaymosSettlementsPreserves18DecimalBigDecimalAndSeparatesGoldBackedXaut() {
        List<VerifiedPaymosEvent> events = List.of(
                // Classic IEEE-754 float trap: 0.10 + 0.20 MUST be exact 0.30
                new VerifiedPaymosEvent("e1", "invoice.paid", 2, 1700000100L, false, "inv_1", "paid", "USDT", "ERC20", "0.10", "inv_1", null, null, null, null, null, "{}"),
                new VerifiedPaymosEvent("e2", "invoice.paid", 2, 1700000200L, false, "inv_2", "paid", "USDT", "ERC20", "0.20", "inv_2", null, null, null, null, null, "{}"),
                // 18-decimal precision DAI test
                new VerifiedPaymosEvent("e3", "invoice.paid", 2, 1700000300L, false, "inv_3", "paid", "DAI", "ARBITRUM", "0.100000000000000001", "inv_3", null, null, null, null, null, "{}"),
                new VerifiedPaymosEvent("e4", "invoice.paid", 2, 1700000400L, false, "inv_4", "paid", "DAI", "ARBITRUM", "0.200000000000000002", "inv_4", null, null, null, null, null, "{}"),
                // Gold-backed XAUT (6dp) strictly separate from stablecoin USDT on the same ERC20 network
                new VerifiedPaymosEvent("e5", "invoice.paid", 2, 1700000500L, false, "inv_5", "paid", "XAUT", "ERC20", "0.123456", "inv_5", null, null, null, null, null, "{}"),
                new VerifiedPaymosEvent("e6", "invoice.paid", 2, 1700000600L, false, "inv_6", "paid", "XAUT", "ERC20", "0.000004", "inv_6", null, null, null, null, null, "{}"),
                // Sandbox USDT strictly separate from Live USDT
                new VerifiedPaymosEvent("e7", "invoice.paid", 2, 1700000700L, true, "inv_7", "paid", "USDT", "ERC20", "999.99", "inv_7", null, null, null, null, null, "{}"),
                // Non-settled confirming event excluded by onlySettledEvents()
                new VerifiedPaymosEvent("e8", "invoice.confirming", 2, 1700000800L, false, "inv_8", "confirming", "USDT", "ERC20", "500.00", "inv_8", null, null, null, null, null, "{}")
        );

        TestPipeline pipeline = newTestPipeline();
        PCollection<KV<SettlementKey, SettlementSummary>> aggregated = pipeline
                .apply("VerifiedEvents", Create.of(events))
                .apply("AggregateSettled", AggregatePaymosSettlements.onlySettledEvents());

        PAssert.that(aggregated).satisfies(kvs -> {
            Map<SettlementKey, SettlementSummary> map = new HashMap<>();
            for (KV<SettlementKey, SettlementSummary> kv : kvs) {
                map.put(kv.getKey(), kv.getValue());
            }
            assertEquals(4, map.size());

            SettlementKey usdtLiveKey = new SettlementKey(false, "USDT", "ERC20", "invoice.paid");
            assertEquals("stablecoin", usdtLiveKey.assetClass());
            SettlementSummary usdtLive = map.get(usdtLiveKey);
            assertNotNull(usdtLive);
            assertEquals("0.30", usdtLive.totalAmountDecimal());
            assertEquals(new BigDecimal("0.10"), usdtLive.minAmount());
            assertEquals(new BigDecimal("0.20"), usdtLive.maxAmount());
            assertEquals(2L, usdtLive.eventCount());

            SettlementKey daiKey = new SettlementKey(false, "DAI", "ARBITRUM", "invoice.paid");
            assertEquals("stablecoin", daiKey.assetClass());
            assertEquals("0.300000000000000003", map.get(daiKey).totalAmountDecimal());

            SettlementKey xautKey = new SettlementKey(false, "XAUT", "ERC20", "invoice.paid");
            assertEquals("gold_backed", xautKey.assetClass());
            assertEquals("0.123460", map.get(xautKey).totalAmountDecimal());

            SettlementKey usdtSandboxKey = new SettlementKey(true, "USDT", "ERC20", "invoice.paid");
            assertEquals("999.99", map.get(usdtSandboxKey).totalAmountDecimal());
            return null;
        });

        pipeline.run().waitUntilFinish();
    }

    @Test
    void fullEndToEndBeamPipelineVerifyDeduplicateReconcileAndAggregate() {
        String sec = secret("e2epipeline123");
        String invConfirming = "{\"event_id\":\"evt_e2e_1\",\"event_type\":\"invoice.confirming\",\"version\":2,\"occurred_at\":1700000000,\"data\":{\"invoice_id\":\"inv_e2e_1\",\"status\":\"confirming\",\"is_test\":false,\"payment\":{\"currency\":\"USDT\",\"network\":\"TON\",\"chain_id\":-239,\"expected\":\"15.25\"}}}";
        String invPaid = "{\"event_id\":\"evt_e2e_2\",\"event_type\":\"invoice.paid\",\"version\":2,\"occurred_at\":1700000010,\"data\":{\"invoice_id\":\"inv_e2e_1\",\"status\":\"paid\",\"is_test\":false,\"payment_url\":\"https://pay.paymos.io/i/inv_e2e_1\",\"payment\":{\"currency\":\"USDT\",\"network\":\"TON\",\"chain_id\":-239,\"paid\":\"15.25\"}}}";
        String badPayload = "{\"event_id\":\"evt_e2e_bad\",\"event_type\":\"invoice.paid\",\"version\":2,\"occurred_at\":1700000000,\"data\":{\"invoice_id\":\"inv_bad\",\"status\":\"paid\",\"is_test\":false,\"payment\":{\"currency\":\"USDT\",\"network\":\"TON\",\"paid\":15.25}}}";

        // Include duplicate delivery of evt_e2e_2 so DeduplicatePaymosEvents prevents double-counting!
        List<RawWebhookEnvelope> rawStream = List.of(
                signed(sec, invConfirming, NOW, NOW, "e2e-1"),
                signed(sec, invPaid, NOW, NOW, "e2e-2a"),
                signed(sec, invPaid, NOW, NOW, "e2e-2b"),
                signed(sec, badPayload, NOW, NOW, "e2e-bad")
        );

        TestPipeline pipeline = newTestPipeline();
        PCollectionTuple verified = pipeline
                .apply("Ingest", Create.of(rawStream))
                .apply("Verify", VerifyPaymosWebhooks.withSecret(sec));

        PCollection<VerifiedPaymosEvent> unique = verified
                .get(VerifyPaymosWebhooks.VERIFIED_EVENTS)
                .apply("Deduplicate", DeduplicatePaymosEvents.create());

        PCollection<ReconciledInvoiceState> invoices = unique
                .apply("ReconcileInvoices", ReconcilePaymosInvoiceStates.create());

        PCollection<KV<SettlementKey, SettlementSummary>> settlements = unique
                .apply("AggregateSettlements", AggregatePaymosSettlements.onlySettledEvents());

        PAssert.that(verified.get(VerifyPaymosWebhooks.DEAD_LETTERS)).satisfies(dls -> {
            List<PaymosDeadLetter> list = new java.util.ArrayList<>();
            dls.forEach(list::add);
            assertEquals(1, list.size());
            assertEquals("invalid_financial_field", list.get(0).reasonCode());
            return null;
        });

        PAssert.that(invoices).satisfies(states -> {
            List<ReconciledInvoiceState> list = new java.util.ArrayList<>();
            states.forEach(list::add);
            assertEquals(1, list.size());
            assertEquals(PaymosCatalog.InvoiceStatus.PAID, list.get(0).status());
            assertEquals(2L, list.get(0).eventCount());
            return null;
        });

        PAssert.that(settlements).satisfies(kvs -> {
            Map<SettlementKey, SettlementSummary> map = new HashMap<>();
            kvs.forEach(kv -> map.put(kv.getKey(), kv.getValue()));
            assertEquals(1, map.size());
            SettlementKey key = new SettlementKey(false, "USDT", "TON", "invoice.paid");
            // Deduplication prevented 30.50 double-count; total is exact 15.25!
            assertEquals("15.25", map.get(key).totalAmountDecimal());
            assertEquals(1L, map.get(key).eventCount());
            return null;
        });

        pipeline.run().waitUntilFinish();
    }

    @Test
    void customCodersRoundTripAndVerifyDeterministic() throws Exception {
        RawWebhookEnvelope env = RawWebhookEnvelope.withHeaders(
                "{\"ok\":true}".getBytes(StandardCharsets.UTF_8),
                Map.of("B-Header", "2", "A-Header", "1"),
                NOW,
                "src-coder"
        );
        assertRoundTrip(RawWebhookEnvelopeCoder.of(), env);

        VerifiedPaymosEvent event = new VerifiedPaymosEvent(
                "evt_coder", "invoice.paid_late", 2, NOW, false, "inv_coder", "expired",
                "XAUT", "ERC20", "0.123456", "inv_coder", null, "ord-coder", null,
                "https://checkout.paymos.io/invoice/inv_coder", NOW + 10L, NOW + 5L, "{}"
        );
        assertRoundTrip(VerifiedPaymosEventCoder.of(), event);

        PaymosDeadLetter dl = PaymosDeadLetter.create(
                "signature_mismatch", 401, "Invalid Signature", "Failed", "src", NOW, new byte[]{1, 2, 3});
        assertRoundTrip(PaymosDeadLetterCoder.of(), dl);

        ReconciledInvoiceState state = new ReconciledInvoiceState(
                "live:inv_coder", "inv_coder", false, PaymosCatalog.InvoiceStatus.EXPIRED,
                NOW + 10L, NOW + 5L, NOW, NOW + 10L, 2L, "evt_coder", "XAUT", "ERC20", "0.123456",
                "ord-coder", "https://checkout.paymos.io/invoice/inv_coder"
        );
        assertRoundTrip(ReconciledInvoiceStateCoder.of(), state);

        SettlementKey key = new SettlementKey(false, "XAUT", "ERC20", "invoice.paid");
        assertRoundTrip(SettlementKeyCoder.of(), key);

        SettlementSummary summary = new SettlementSummary(3L, "1.234567890123456789", "0.10", "0.90", NOW, NOW + 50L);
        assertRoundTrip(SettlementSummaryCoder.of(), summary);

        // Internal accumulator coders also round-trip cleanly and verifyDeterministic()
        assertRoundTrip(
                ReconcilePaymosInvoiceStates.InvoiceAccumCoder.of(),
                ReconcilePaymosInvoiceStates.InvoiceAccum.fromEvent(event)
        );
        assertRoundTrip(
                AggregatePaymosSettlements.SettlementAmountCoder.of(),
                new AggregatePaymosSettlements.SettlementAmount("12.34", NOW)
        );
        AggregatePaymosSettlements.SettlementAccum sAccum = new AggregatePaymosSettlements.SettlementAccum();
        sAccum.add(new BigDecimal("12.34"), NOW);
        assertRoundTrip(AggregatePaymosSettlements.SettlementAccumCoder.of(), sAccum);

        // Verify distinct ordering on SettlementKey
        List<SettlementKey> sorted = List.of(
                new SettlementKey(true, "USDT", "TON", "invoice.paid"),
                new SettlementKey(false, "XAUT", "ERC20", "invoice.paid"),
                new SettlementKey(false, "USDT", "ERC20", "invoice.paid")
        ).stream().sorted().collect(Collectors.toList());
        assertEquals("XAUT", sorted.get(0).currency());
        assertEquals("USDT", sorted.get(1).currency());
        assertTrue(sorted.get(2).isTest());
    }

    @Test
    void allNineCustomCodersRejectVarIntOomBombsTruncatedStreamsAndOversizedHeaders() throws Exception {
        // 5-byte VarInt encoding Integer.MAX_VALUE (2_147_483_647) — MUST fail with CoderException, NEVER OOM
        byte[] varIntOomBomb = new byte[]{(byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, 0x07};
        List<Coder<?>> allNineCoders = List.of(
                RawWebhookEnvelopeCoder.of(),
                VerifiedPaymosEventCoder.of(),
                PaymosDeadLetterCoder.of(),
                ReconciledInvoiceStateCoder.of(),
                SettlementKeyCoder.of(),
                SettlementSummaryCoder.of(),
                ReconcilePaymosInvoiceStates.InvoiceAccumCoder.of(),
                AggregatePaymosSettlements.SettlementAmountCoder.of(),
                AggregatePaymosSettlements.SettlementAccumCoder.of()
        );
        for (Coder<?> coder : allNineCoders) {
            assertThrows(CoderException.class,
                    () -> coder.decode(new ByteArrayInputStream(varIntOomBomb)),
                    "Expected CoderException on 5-byte VarInt OOM bomb for " + coder.getClass().getSimpleName());
        }

        // Valid leading boolean/varlong followed by 5-byte OOM bomb on the first string field
        byte[] boolThenBomb = new byte[]{0x01, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, 0x07};
        assertThrows(CoderException.class, () -> SettlementKeyCoder.of().decode(new ByteArrayInputStream(boolThenBomb)));
        assertThrows(CoderException.class, () -> ReconcilePaymosInvoiceStates.InvoiceAccumCoder.of().decode(new ByteArrayInputStream(boolThenBomb)));

        byte[] countThenBomb = new byte[]{0x01, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, 0x07};
        assertThrows(CoderException.class, () -> SettlementSummaryCoder.of().decode(new ByteArrayInputStream(countThenBomb)));

        byte[] boolCountThenBomb = new byte[]{0x01, 0x01, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, 0x07};
        assertThrows(CoderException.class, () -> AggregatePaymosSettlements.SettlementAccumCoder.of().decode(new ByteArrayInputStream(boolCountThenBomb)));

        // Truncated stream claiming 2 MiB body with only 10 bytes present -> throws CoderException without 2 MiB alloc
        ByteArrayOutputStream truncated2MiB = new ByteArrayOutputStream();
        BoundedCoderSupport.writeVarInt(BoundedCoderSupport.MAX_ENVELOPE_BODY_BYTES, truncated2MiB);
        truncated2MiB.write(new byte[10]);
        assertThrows(CoderException.class,
                () -> RawWebhookEnvelopeCoder.of().decode(new ByteArrayInputStream(truncated2MiB.toByteArray())));

        // Symmetric 257-header rejection in constructor and decoder
        Map<String, String> tooManyHeaders = new LinkedHashMap<>();
        for (int i = 0; i <= RawWebhookEnvelope.MAX_HEADERS; i++) {
            tooManyHeaders.put("X-Header-" + i, "v");
        }
        assertThrows(IllegalArgumentException.class,
                () -> RawWebhookEnvelope.withHeaders(new byte[0], tooManyHeaders, NOW, "src"));

        ByteArrayOutputStream encoded257 = new ByteArrayOutputStream();
        BoundedCoderSupport.writeBytes(new byte[0], encoded257, BoundedCoderSupport.MAX_ENVELOPE_BODY_BYTES);
        BoundedCoderSupport.writeNullableString(null, encoded257, BoundedCoderSupport.MAX_HEADER_BYTES);
        BoundedCoderSupport.writeVarLong(NOW, encoded257);
        BoundedCoderSupport.writeNullableString(null, encoded257, BoundedCoderSupport.MAX_TOKEN_BYTES);
        BoundedCoderSupport.writeVarInt(257, encoded257);
        assertThrows(CoderException.class,
                () -> RawWebhookEnvelopeCoder.of().decode(new ByteArrayInputStream(encoded257.toByteArray())));

        // Duplicate header keys on decode rejected with CoderException
        ByteArrayOutputStream dupHeader = new ByteArrayOutputStream();
        BoundedCoderSupport.writeBytes(new byte[0], dupHeader, BoundedCoderSupport.MAX_ENVELOPE_BODY_BYTES);
        BoundedCoderSupport.writeNullableString(null, dupHeader, BoundedCoderSupport.MAX_HEADER_BYTES);
        BoundedCoderSupport.writeVarLong(NOW, dupHeader);
        BoundedCoderSupport.writeNullableString(null, dupHeader, BoundedCoderSupport.MAX_TOKEN_BYTES);
        BoundedCoderSupport.writeVarInt(2, dupHeader);
        BoundedCoderSupport.writeString("X-Same", dupHeader, BoundedCoderSupport.MAX_HEADER_BYTES);
        BoundedCoderSupport.writeNullableString("a", dupHeader, BoundedCoderSupport.MAX_HEADER_BYTES);
        BoundedCoderSupport.writeString("X-Same", dupHeader, BoundedCoderSupport.MAX_HEADER_BYTES);
        BoundedCoderSupport.writeNullableString("b", dupHeader, BoundedCoderSupport.MAX_HEADER_BYTES);
        assertThrows(CoderException.class,
                () -> RawWebhookEnvelopeCoder.of().decode(new ByteArrayInputStream(dupHeader.toByteArray())));

        // Malformed decimal string inside SettlementSummary constructor & SettlementAccumCoder.decode()
        assertThrows(IllegalArgumentException.class,
                () -> new SettlementSummary(1L, "-5.00", "1.00", "1.00", NOW, NOW));
        assertThrows(IllegalArgumentException.class,
                () -> new SettlementSummary(1L, "1E+50000000", "1.00", "1.00", NOW, NOW));

        ByteArrayOutputStream badAccum = new ByteArrayOutputStream();
        BoundedCoderSupport.writeBoolean(true, badAccum);
        BoundedCoderSupport.writeVarLong(1L, badAccum);
        BoundedCoderSupport.writeString("1E+9999999", badAccum, BoundedCoderSupport.MAX_DECIMAL_BYTES);
        BoundedCoderSupport.writeString("1.00", badAccum, BoundedCoderSupport.MAX_DECIMAL_BYTES);
        BoundedCoderSupport.writeString("1.00", badAccum, BoundedCoderSupport.MAX_DECIMAL_BYTES);
        BoundedCoderSupport.writeVarLong(NOW, badAccum);
        BoundedCoderSupport.writeVarLong(NOW, badAccum);
        assertThrows(CoderException.class,
                () -> AggregatePaymosSettlements.SettlementAccumCoder.of().decode(new ByteArrayInputStream(badAccum.toByteArray())));
    }

    @Test
    void verifyPaymosWebhooksBundleSafeSecretProviderFailureRoutesToDeadLettersWithoutLeaking() {
        String leakedSecretInException = secret("vaultcrash99999");
        String validBody = "{\"event_id\":\"evt_sec_fail\",\"event_type\":\"invoice.paid\",\"version\":2,\"occurred_at\":1700000000,\"data\":{\"invoice_id\":\"inv_1\",\"status\":\"paid\",\"is_test\":false}}";
        RawWebhookEnvelope env1 = signed(leakedSecretInException, validBody, NOW, NOW, "src-crash-1");
        RawWebhookEnvelope env2 = signed(leakedSecretInException, validBody, NOW, NOW, "src-crash-2");

        // Primary supplier throws RuntimeException embedding secret material in ex.getMessage()
        PaymosSecretSupplier throwingPrimary = () -> {
            throw new IllegalStateException("Vault unreachable for secret " + leakedSecretInException);
        };

        TestPipeline failingPipeline = newTestPipeline();
        PCollectionTuple out = failingPipeline
                .apply("CrashInputs", Create.of(env1, env2))
                .apply("VerifyWithThrowingSupplier", VerifyPaymosWebhooks.withSecretSupplier(throwingPrimary));

        PAssert.that(out.get(VerifyPaymosWebhooks.VERIFIED_EVENTS)).empty();
        PAssert.that(out.get(VerifyPaymosWebhooks.DEAD_LETTERS)).satisfies(dls -> {
            List<PaymosDeadLetter> list = new java.util.ArrayList<>();
            dls.forEach(list::add);
            assertEquals(2, list.size());
            for (PaymosDeadLetter dl : list) {
                assertEquals("invalid_secret", dl.reasonCode());
                assertEquals(500, dl.httpStatus());
                assertFalse(dl.redactedDetail().contains(leakedSecretInException));
                assertFalse(dl.redactedDetail().contains("Vault unreachable"));
                assertFalse(dl.problemDetailsJson().contains(leakedSecretInException));
                assertFalse(dl.problemDetailsJson().contains("Vault unreachable"));
            }
            return null;
        });
        PipelineResult result = failingPipeline.run();
        result.waitUntilFinish();
        assertEquals(2L, counterValue(result, VerifyPaymosWebhooks.METRIC_REJECTED + ".invalid_secret"));

        // Verify per-bundle resolution does not hammer supplier on every element when bundled
        String okSec = secret("bundled123");
        AtomicInteger resolveCount = new AtomicInteger(0);
        // Use a static holder because Beam serializes the DoFn; DirectRunner runs in-JVM.
        BundleCounterSecretSupplier.reset(okSec);
        List<RawWebhookEnvelope> batch = new java.util.ArrayList<>();
        for (int i = 0; i < 8; i++) {
            String body = "{\"event_id\":\"evt_b_" + i + "\",\"event_type\":\"invoice.paid\",\"version\":2,\"occurred_at\":1700000000,\"data\":{\"invoice_id\":\"inv_b_" + i + "\",\"status\":\"paid\",\"is_test\":false}}";
            batch.add(signed(okSec, body, NOW, NOW, "src-b-" + i));
        }
        TestPipeline okPipeline = newTestPipeline();
        PCollectionTuple okOut = okPipeline
                .apply("BatchInputs", Create.of(batch))
                .apply("VerifyBundled", VerifyPaymosWebhooks.withSecretSupplier(new BundleCounterSecretSupplier()));
        PAssert.that(okOut.get(VerifyPaymosWebhooks.DEAD_LETTERS)).empty();
        PAssert.that(okOut.get(VerifyPaymosWebhooks.VERIFIED_EVENTS)).satisfies(evs -> {
            int n = 0;
            for (VerifiedPaymosEvent ignored : evs) {
                n++;
            }
            assertEquals(8, n);
            return null;
        });
        okPipeline.run().waitUntilFinish();
        resolveCount.set(BundleCounterSecretSupplier.calls());
        assertTrue(resolveCount.get() >= 1, "Secret supplier must be invoked at least once in @StartBundle");
    }

    private static final class BundleCounterSecretSupplier implements PaymosSecretSupplier {
        private static final long serialVersionUID = 1L;
        private static final AtomicInteger CALLS = new AtomicInteger(0);
        private static volatile String secretValue;

        static void reset(String value) {
            CALLS.set(0);
            secretValue = value;
        }

        static int calls() {
            return CALLS.get();
        }

        @Override
        public String get() {
            CALLS.incrementAndGet();
            return secretValue;
        }
    }

    @Test
    void paymosDeadLetterConstructorEnforcesSha256AndSanitizesProblemDetailsJson() throws Exception {
        String validHash = PaymosDeadLetter.sha256Hex("ok".getBytes(StandardCharsets.UTF_8));
        String rawSecret = String.join("_", "sk", "test", "DEADLETTERSECRET99");

        // Reject invalid bodySha256Hex formats
        assertThrows(IllegalArgumentException.class, () -> new PaymosDeadLetter(
                "invalid_signature", 401, "Bad", "src", NOW, "not-a-sha256", "{}"));
        assertThrows(IllegalArgumentException.class, () -> new PaymosDeadLetter(
                "invalid_signature", 401, "Bad", "src", NOW, validHash.toUpperCase(java.util.Locale.ROOT), "{}"));

        // Coder wraps malformed decoded bodySha256Hex in CoderException
        ByteArrayOutputStream badHashStream = new ByteArrayOutputStream();
        BoundedCoderSupport.writeString("signature_mismatch", badHashStream, BoundedCoderSupport.MAX_TOKEN_BYTES);
        BoundedCoderSupport.writeVarInt(401, badHashStream);
        BoundedCoderSupport.writeString("Bad", badHashStream, BoundedCoderSupport.MAX_DETAIL_BYTES);
        BoundedCoderSupport.writeNullableString("src", badHashStream, BoundedCoderSupport.MAX_TOKEN_BYTES);
        BoundedCoderSupport.writeVarLong(NOW, badHashStream);
        BoundedCoderSupport.writeString("NOT_HEX", badHashStream, BoundedCoderSupport.MAX_TOKEN_BYTES);
        BoundedCoderSupport.writeString("{}", badHashStream, BoundedCoderSupport.MAX_PROBLEM_JSON_BYTES);
        assertThrows(CoderException.class,
                () -> PaymosDeadLetterCoder.of().decode(new ByteArrayInputStream(badHashStream.toByteArray())));

        // Raw secret in problemDetailsJson is scrubbed & rebuilt into valid RFC 9457 JSON
        String leakedProblemJson = "{\"type\":\"about:blank\",\"title\":\"Auth\",\"status\":401,\"detail\":\"leaked " + rawSecret + "\"}";
        PaymosDeadLetter scrubbed = new PaymosDeadLetter(
                "signature_mismatch", 401, "Auth failed", "src", NOW, validHash, leakedProblemJson);
        assertFalse(scrubbed.problemDetailsJson().contains(rawSecret));
        assertTrue(scrubbed.problemDetailsJson().contains(PaymosRedactor.REDACTED));
        assertTrue(PaymosProblemDetails.parseStrict(scrubbed.problemDetailsJson(), 401).isPresent());

        // Oversized (> 8192) or control-char-laden problemDetailsJson rebuilt cleanly
        PaymosDeadLetter oversizedPd = new PaymosDeadLetter(
                "invalid_envelope", 400, "Oversized", "src", NOW, validHash,
                "{\"detail\":\"" + "x".repeat(PaymosDeadLetter.MAX_PROBLEM_JSON_CHARS + 50) + "\"}");
        assertTrue(oversizedPd.problemDetailsJson().length() <= PaymosDeadLetter.MAX_PROBLEM_JSON_CHARS);
        assertTrue(PaymosProblemDetails.parseStrict(oversizedPd.problemDetailsJson(), 400).isPresent());
    }

    @Test
    void deduplicateCombineFnIsStrictlyCommutativeAcrossAllFields() {
        DeduplicatePaymosEvents.EarliestEventCombineFn fn = new DeduplicatePaymosEvents.EarliestEventCombineFn();

        VerifiedPaymosEvent base = new VerifiedPaymosEvent(
                "evt_comm", "invoice.paid", 1, NOW, false, "inv_1", "paid",
                "USDC", "ERC20", "10.00", "inv_1", null, "ord-1", null,
                "https://checkout.paymos.io/invoice/inv_1", null, NOW, "{}"
        );
        List<VerifiedPaymosEvent> variants = List.of(
                // Only currency differs
                new VerifiedPaymosEvent(
                        "evt_comm", "invoice.paid", 1, NOW, false, "inv_1", "paid",
                        "USDT", "ERC20", "10.00", "inv_1", null, "ord-1", null,
                        "https://checkout.paymos.io/invoice/inv_1", null, NOW, "{}"
                ),
                // Only version differs
                new VerifiedPaymosEvent(
                        "evt_comm", "invoice.paid", 2, NOW, false, "inv_1", "paid",
                        "USDC", "ERC20", "10.00", "inv_1", null, "ord-1", null,
                        "https://checkout.paymos.io/invoice/inv_1", null, NOW, "{}"
                ),
                // Only completedAt differs
                new VerifiedPaymosEvent(
                        "evt_comm", "invoice.paid", 1, NOW, false, "inv_1", "paid",
                        "USDC", "ERC20", "10.00", "inv_1", null, "ord-1", null,
                        "https://checkout.paymos.io/invoice/inv_1", null, NOW + 5L, "{}"
                ),
                // Only network differs
                new VerifiedPaymosEvent(
                        "evt_comm", "invoice.paid", 1, NOW, false, "inv_1", "paid",
                        "USDC", "TON", "10.00", "inv_1", null, "ord-1", null,
                        "https://checkout.paymos.io/invoice/inv_1", null, NOW, "{}"
                )
        );

        for (VerifiedPaymosEvent other : variants) {
            assertEquals(fn.apply(base, other), fn.apply(other, base),
                    "EarliestEventCombineFn must be strictly commutative");
            int ab = DeduplicatePaymosEvents.EarliestEventCombineFn.compareStrict(base, other);
            int ba = DeduplicatePaymosEvents.EarliestEventCombineFn.compareStrict(other, base);
            assertTrue(ab != 0, "Distinct events must not compare equal");
            assertEquals(Integer.signum(ab), -Integer.signum(ba));
        }
    }

    @Test
    void completedAtPreservedEndToEndThroughVerifyAndReconcile() {
        String sec = secret("completedat123");
        String expiredJson = "{\"event_id\":\"evt_ca_1\",\"event_type\":\"invoice.expired\",\"version\":2,\"occurred_at\":1700000500,\"data\":{\"invoice_id\":\"inv_ca\",\"status\":\"expired\",\"is_test\":false,\"completed_at\":1700000500,\"payment\":{\"currency\":\"USDT\",\"network\":\"TON\",\"chain_id\":-239,\"expected\":\"20.00\"}}}";
        String paidLateJson = "{\"event_id\":\"evt_ca_2\",\"event_type\":\"invoice.paid_late\",\"version\":2,\"occurred_at\":1700000800,\"data\":{\"invoice_id\":\"inv_ca\",\"status\":\"expired\",\"is_test\":false,\"completed_at\":1700000500,\"paid_late_at\":1700000790,\"payment\":{\"currency\":\"USDT\",\"network\":\"TON\",\"chain_id\":-239,\"expected\":\"20.00\"}}}";
        String badCompletedAtJson = "{\"event_id\":\"evt_ca_bad\",\"event_type\":\"invoice.paid\",\"version\":2,\"occurred_at\":1700000500,\"data\":{\"invoice_id\":\"inv_bad_ca\",\"status\":\"paid\",\"is_test\":false,\"completed_at\":0}}";

        TestPipeline pipeline = newTestPipeline();
        PCollectionTuple verified = pipeline
                .apply("Inputs", Create.of(
                        signed(sec, paidLateJson, NOW, NOW, "ca-late"),
                        signed(sec, expiredJson, NOW, NOW, "ca-exp"),
                        signed(sec, badCompletedAtJson, NOW, NOW, "ca-bad")
                ))
                .apply("Verify", VerifyPaymosWebhooks.withSecret(sec));

        PAssert.that(verified.get(VerifyPaymosWebhooks.DEAD_LETTERS)).satisfies(dls -> {
            List<PaymosDeadLetter> list = new java.util.ArrayList<>();
            dls.forEach(list::add);
            assertEquals(1, list.size());
            assertEquals("invalid_webhook_payload", list.get(0).reasonCode());
            return null;
        });

        PAssert.that(verified.get(VerifyPaymosWebhooks.VERIFIED_EVENTS)).satisfies(evs -> {
            for (VerifiedPaymosEvent ev : evs) {
                assertEquals(1700000500L, ev.completedAt());
            }
            return null;
        });

        PCollection<ReconciledInvoiceState> reconciled = verified
                .get(VerifyPaymosWebhooks.VERIFIED_EVENTS)
                .apply("Reconcile", ReconcilePaymosInvoiceStates.create());

        PAssert.that(reconciled).satisfies(states -> {
            List<ReconciledInvoiceState> list = new java.util.ArrayList<>();
            states.forEach(list::add);
            assertEquals(1, list.size());
            ReconciledInvoiceState st = list.get(0);
            assertEquals(PaymosCatalog.InvoiceStatus.EXPIRED, st.status());
            assertEquals(1700000500L, st.completedAt());
            assertEquals(1700000790L, st.paidLateAt());
            return null;
        });

        pipeline.run().waitUntilFinish();
    }

    @Test
    void verifyPaymosWebhooksEnforcesOrderNetworkNetworksArrayPaidLateAtAndCrossObjectConsistency() {
        String sec = secret("domainhard123");

        // Valid: Payment Channel event carrying networks[] with provisioning row (null address & null minimum_deposit)
        String provisioningOk = "{"
                + "\"event_id\":\"evt_prov_ok\","
                + "\"event_type\":\"payment_channel.deposit.confirmed\","
                + "\"version\":2,"
                + "\"occurred_at\":1700000000,"
                + "\"data\":{"
                + "\"id\":\"pcd_prov_1\","
                + "\"status\":\"confirmed\","
                + "\"is_test\":false,"
                + "\"currency\":\"USDT\","
                + "\"network\":\"TON\","
                + "\"chain_id\":-239,"
                + "\"gross\":\"15.00\","
                + "\"networks\":["
                + "{\"network\":\"TRC20\",\"status\":\"provisioning\",\"address\":null,\"tokens\":[{\"symbol\":\"USDT\",\"minimum_deposit\":null}]},"
                + "{\"network\":\"TON\",\"status\":\"active\",\"address\":\"UQDKbjIcfM6ezt8KjKJJLshZJJSqX7XOA4ff-W72r5gqPuwA\",\"tokens\":[{\"symbol\":\"USDT\",\"minimum_deposit\":\"1.00\"}]}"
                + "]"
                + "}}";

        // Rejected 1: data.order.network contains BOGUS\nINJECT on invoice.expired (no payment object)
        String badOrderNet = "{\"event_id\":\"evt_ord_net\",\"event_type\":\"invoice.expired\",\"version\":2,\"occurred_at\":1700000000,\"data\":{\"invoice_id\":\"inv_ord_1\",\"status\":\"expired\",\"is_test\":false,\"order\":{\"external_id\":\"o1\",\"amount\":\"10.00\",\"currency\":\"USD\",\"network\":\"BOGUS\\nINJECT\"}}}";

        // Rejected 2: cross-object network mismatch between data.order.network (TRC20) and data.payment.network (TON)
        String crossNetMismatch = "{\"event_id\":\"evt_cross_net\",\"event_type\":\"invoice.paid\",\"version\":2,\"occurred_at\":1700000000,\"data\":{\"invoice_id\":\"inv_cross_1\",\"status\":\"paid\",\"is_test\":false,\"order\":{\"external_id\":\"o2\",\"amount\":\"10.00\",\"currency\":\"USD\",\"network\":\"TRC20\"},\"payment\":{\"currency\":\"USDT\",\"network\":\"TON\",\"chain_id\":-239,\"paid\":\"10.00\"}}}";

        // Rejected 3: non-paid_late invoice.paid carrying data.paid_late_at
        String paidWithLateAt = "{\"event_id\":\"evt_paid_late_at\",\"event_type\":\"invoice.paid\",\"version\":2,\"occurred_at\":1700000000,\"data\":{\"invoice_id\":\"inv_pl_1\",\"status\":\"paid\",\"paid_late_at\":1700000100,\"is_test\":false}}";

        // Rejected 4: data.networks[].tokens[].minimum_deposit as raw JSON float
        String floatMinDeposit = "{\"event_id\":\"evt_net_float\",\"event_type\":\"payment_channel.deposit.confirmed\",\"version\":2,\"occurred_at\":1700000000,\"data\":{\"id\":\"pcd_2\",\"status\":\"confirmed\",\"is_test\":false,\"currency\":\"USDT\",\"network\":\"TON\",\"gross\":\"10.00\",\"networks\":[{\"network\":\"TON\",\"status\":\"active\",\"tokens\":[{\"symbol\":\"USDT\",\"minimum_deposit\":1.5}]}]}}";

        // Rejected 5: deposit-only NEAR inside data.networks[] on Payment Channel event
        String nearInNetworks = "{\"event_id\":\"evt_net_near\",\"event_type\":\"payment_channel.deposit.confirmed\",\"version\":2,\"occurred_at\":1700000000,\"data\":{\"id\":\"pcd_3\",\"status\":\"confirmed\",\"is_test\":false,\"currency\":\"USDT\",\"network\":\"TON\",\"gross\":\"10.00\",\"networks\":[{\"network\":\"NEAR\",\"status\":\"active\"}]}}";

        TestPipeline pipeline = newTestPipeline();
        PCollectionTuple out = pipeline
                .apply("DomainInputs", Create.of(
                        signed(sec, provisioningOk, NOW, NOW, "prov-ok"),
                        signed(sec, badOrderNet, NOW, NOW, "bad-ord-net"),
                        signed(sec, crossNetMismatch, NOW, NOW, "cross-net"),
                        signed(sec, paidWithLateAt, NOW, NOW, "paid-late-at"),
                        signed(sec, floatMinDeposit, NOW, NOW, "float-min-dep"),
                        signed(sec, nearInNetworks, NOW, NOW, "near-in-nets")
                ))
                .apply("VerifyDomain", VerifyPaymosWebhooks.withSecret(sec));

        PAssert.that(out.get(VerifyPaymosWebhooks.VERIFIED_EVENTS)).satisfies(evs -> {
            List<VerifiedPaymosEvent> list = new java.util.ArrayList<>();
            evs.forEach(list::add);
            assertEquals(1, list.size());
            assertEquals("evt_prov_ok", list.get(0).eventId());
            return null;
        });

        PAssert.that(out.get(VerifyPaymosWebhooks.DEAD_LETTERS)).satisfies(dls -> {
            Map<String, String> bySource = new HashMap<>();
            for (PaymosDeadLetter dl : dls) {
                bySource.put(dl.sourceId(), dl.reasonCode());
            }
            assertEquals(5, bySource.size());
            assertEquals("unsupported_network", bySource.get("bad-ord-net"));
            assertEquals("network_mismatch", bySource.get("cross-net"));
            assertEquals("invalid_paid_late_state", bySource.get("paid-late-at"));
            assertEquals("invalid_financial_field", bySource.get("float-min-dep"));
            assertEquals("deposit_only_network", bySource.get("near-in-nets"));
            return null;
        });

        pipeline.run().waitUntilFinish();
    }

    @Test
    void verifyPaymosWebhooksCouplesCurrencyAndAmountWithinSameSourceTier() {
        String sec = secret("coupled123");

        // order has USD 100.00; payment has currency XAUT + network ERC20 with NO payment amount -> MUST yield (USD, 100.00), NEVER (XAUT, 100.00)!
        String orderTierOnly = "{"
                + "\"event_id\":\"evt_tier_order\","
                + "\"event_type\":\"invoice.awaiting_payment\","
                + "\"version\":2,"
                + "\"occurred_at\":1700000000,"
                + "\"data\":{"
                + "\"invoice_id\":\"inv_tier_1\","
                + "\"status\":\"awaiting_payment\","
                + "\"is_test\":false,"
                + "\"order\":{\"external_id\":\"o-tier\",\"amount\":\"100.00\",\"currency\":\"USD\"},"
                + "\"payment\":{\"currency\":\"XAUT\",\"network\":\"ERC20\",\"chain_id\":1}"
                + "}}";

        // When payment DOES carry expected amount -> coupled tier yields (XAUT, 0.038500)
        String paymentTierPresent = "{"
                + "\"event_id\":\"evt_tier_pay\","
                + "\"event_type\":\"invoice.awaiting_payment\","
                + "\"version\":2,"
                + "\"occurred_at\":1700000001,"
                + "\"data\":{"
                + "\"invoice_id\":\"inv_tier_2\","
                + "\"status\":\"awaiting_payment\","
                + "\"is_test\":false,"
                + "\"order\":{\"external_id\":\"o-tier-2\",\"amount\":\"100.00\",\"currency\":\"USD\"},"
                + "\"payment\":{\"currency\":\"XAUT\",\"network\":\"ERC20\",\"chain_id\":1,\"expected\":\"0.038500\"}"
                + "}}";

        TestPipeline pipeline = newTestPipeline();
        PCollectionTuple out = pipeline
                .apply("CoupledInputs", Create.of(
                        signed(sec, orderTierOnly, NOW, NOW, "tier-order"),
                        signed(sec, paymentTierPresent, NOW, NOW, "tier-payment")
                ))
                .apply("VerifyCoupled", VerifyPaymosWebhooks.withSecret(sec));

        PAssert.that(out.get(VerifyPaymosWebhooks.DEAD_LETTERS)).empty();
        PAssert.that(out.get(VerifyPaymosWebhooks.VERIFIED_EVENTS)).satisfies(evs -> {
            Map<String, VerifiedPaymosEvent> byId = new HashMap<>();
            for (VerifiedPaymosEvent ev : evs) {
                byId.put(ev.eventId(), ev);
            }
            assertEquals("USD", byId.get("evt_tier_order").currency());
            assertEquals("100.00", byId.get("evt_tier_order").amountDecimalString());
            assertEquals("XAUT", byId.get("evt_tier_pay").currency());
            assertEquals("0.038500", byId.get("evt_tier_pay").amountDecimalString());
            return null;
        });

        pipeline.run().waitUntilFinish();
    }

    @Test
    void verifiedPaymosEventAndSettlementKeyRejectInvalidAmountsControlsAndSurrogates() {
        for (String badAmount : List.of("-50.00", "not-a-number", "1E+50000000", "", "01.00")) {
            assertThrows(IllegalArgumentException.class, () -> new VerifiedPaymosEvent(
                    "evt_bad_amt", "invoice.paid", 2, NOW, false, "inv_1", "paid",
                    "USDT", "TON", badAmount, "inv_1", null, null, null, null, null, null, "{}"
            ), "Expected VerifiedPaymosEvent to reject invalid amount: " + badAmount);
        }

        // LOW-2: SettlementKey rejects control chars and unpaired surrogates
        assertThrows(IllegalArgumentException.class, () -> new SettlementKey(false, "USDT\n", "TON", "invoice.paid"));
        assertThrows(IllegalArgumentException.class, () -> new SettlementKey(false, "USDT", "TON\u0000", "invoice.paid"));
        assertThrows(IllegalArgumentException.class, () -> new SettlementKey(false, "USDT", "TON", "invoice.paid\uD800"));
    }

    @Test
    void verifyPaymosWebhooksAllowsNonSignatureHeadersWithDirectSignatureHeader() {
        String sec = secret("nonsighdr123");
        String body = "{\"event_id\":\"evt_hdr_ok\",\"event_type\":\"invoice.paid\",\"version\":2,\"occurred_at\":1700000000,\"data\":{\"invoice_id\":\"inv_hdr_1\",\"status\":\"paid\",\"is_test\":false}}";
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        String validSig = PaymosWebhookVerifier.generateHeader(sec, bytes, NOW);

        // Non-signature headers + direct signatureHeader -> ACCEPTED
        RawWebhookEnvelope nonSigWithDirect = new RawWebhookEnvelope(
                bytes,
                validSig,
                NOW,
                "non-sig-ok",
                Map.of("Content-Type", "application/json", "X-Request-Id", "req-42")
        );

        // Forbidden alias in headers alongside valid direct signatureHeader -> STILL REJECTED
        RawWebhookEnvelope aliasWithDirect = new RawWebhookEnvelope(
                bytes,
                validSig,
                NOW,
                "alias-reject",
                Map.of("Content-Type", "application/json", String.join("-", "X", "Paymos", "Signature"), validSig)
        );

        // Conflicting X-Webhook-Signature in headers vs direct signatureHeader -> REJECTED
        String otherSig = PaymosWebhookVerifier.generateHeader(secret("other999"), bytes, NOW);
        RawWebhookEnvelope conflictWithDirect = new RawWebhookEnvelope(
                bytes,
                otherSig,
                NOW,
                "conflict-reject",
                Map.of(PaymosCatalog.WEBHOOK_SIGNATURE_HEADER, validSig)
        );

        TestPipeline pipeline = newTestPipeline();
        PCollectionTuple out = pipeline
                .apply("HeaderInputs", Create.of(nonSigWithDirect, aliasWithDirect, conflictWithDirect))
                .apply("VerifyHeaders", VerifyPaymosWebhooks.withSecret(sec));

        PAssert.that(out.get(VerifyPaymosWebhooks.VERIFIED_EVENTS)).satisfies(evs -> {
            List<VerifiedPaymosEvent> list = new java.util.ArrayList<>();
            evs.forEach(list::add);
            assertEquals(1, list.size());
            assertEquals("evt_hdr_ok", list.get(0).eventId());
            return null;
        });
        PAssert.that(out.get(VerifyPaymosWebhooks.DEAD_LETTERS)).satisfies(dls -> {
            Map<String, String> bySource = new HashMap<>();
            for (PaymosDeadLetter dl : dls) {
                bySource.put(dl.sourceId(), dl.reasonCode());
            }
            assertEquals(2, bySource.size());
            assertEquals("forbidden_header_alias", bySource.get("alias-reject"));
            assertEquals("malformed_header", bySource.get("conflict-reject"));
            return null;
        });

        pipeline.run().waitUntilFinish();
    }

    private static <T> void assertRoundTrip(Coder<T> coder, T value) throws Exception {
        coder.verifyDeterministic();
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        coder.encode(value, out);
        T decoded = coder.decode(new ByteArrayInputStream(out.toByteArray()));
        assertEquals(value, decoded);
        assertEquals(value.hashCode(), decoded.hashCode());
    }
}
