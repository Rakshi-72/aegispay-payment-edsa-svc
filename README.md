# aegispay-payment-edsa-svc

Independent **EDSA** (REST + Kafka Outbox) payment orchestrator microservice backed by MongoDB Replica Set (`payments_db`, port `8081`).

Prerequisites in local Maven `.m2` (or artifact registry): `aegispay-platform-bom`, `aegispay-platform-contracts`, `aegispay-platform-sdk`.

```powershell
mvn -B -ntp clean verify
```
