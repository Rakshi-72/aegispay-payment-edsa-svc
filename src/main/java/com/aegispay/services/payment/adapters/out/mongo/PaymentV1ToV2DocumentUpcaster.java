package com.aegispay.services.payment.adapters.out.mongo;

import com.aegispay.sdk.persistence.mongo.UpcasterChain.DocumentUpcaster;
import org.bson.Document;

/**
 * Expand-and-Contract lazy BSON upcaster upgrading v1 payment documents to v2 in memory:
 * mirrors {@code referenceId} into {@code merchantOrderId} and derives {@code riskDecision}.
 */
public final class PaymentV1ToV2DocumentUpcaster implements DocumentUpcaster {

    @Override
    public int sourceVersion() {
        return 1;
    }

    @Override
    public Document upcast(Document document) {
        if (!document.containsKey("merchantOrderId") && document.containsKey("referenceId")) {
            document.put("merchantOrderId", document.getString("referenceId"));
        }
        if (!document.containsKey("riskDecision") && document.get("riskScore") instanceof Integer score) {
            String decision = score >= 80 ? "BLOCK" : (score >= 40 ? "REVIEW" : "ALLOW");
            document.put("riskDecision", decision);
        }
        return document;
    }
}
