# aegispay-ledger-edsa-svc

Independent **EDSA** (Kafka Inbox + Double-Entry + REST) ledger microservice backed by MongoDB Replica Set (`ledger_db`, port `8082`).

Prerequisites in local Maven `.m2` (or artifact registry): `aegispay-platform-bom`, `aegispay-platform-contracts`, `aegispay-platform-sdk`.

```powershell
mvn -B -ntp clean verify
```
