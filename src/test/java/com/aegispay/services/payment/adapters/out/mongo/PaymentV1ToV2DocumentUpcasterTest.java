package com.aegispay.services.payment.adapters.out.mongo;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.aegispay.sdk.persistence.mongo.UpcasterChain;
import java.util.List;
import org.bson.Document;
import org.junit.jupiter.api.Test;

class PaymentV1ToV2DocumentUpcasterTest {

    @Test
    void upcastsV1PaymentDocumentToV2WithoutDroppingLegacyField() {
        Document v1 = new Document()
                .append("paymentId", "pay-legacy")
                .append("referenceId", "order-42")
                .append("riskScore", 18)
                .append("schemaVersion", 1);

        Document v2 = new UpcasterChain(List.of(new PaymentV1ToV2DocumentUpcaster())).upcastToLatest(v1);
        assertEquals(2, v2.getInteger("schemaVersion"));
        assertEquals("order-42", v2.getString("merchantOrderId"));
        assertEquals("order-42", v2.getString("referenceId"));
        assertEquals("ALLOW", v2.getString("riskDecision"));
    }
}
