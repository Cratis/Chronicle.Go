```go
func registerLedger(ctx context.Context, store *chronicle.EventStore) error {
    return store.ExternalServices().Register(ctx, "Ledger",
        externalservices.GRPC("https://ledger.example.com"),
        externalservices.AllowWrites(),
        externalservices.GRPCUpsertWithIdempotency("PutAccount", "ledger.Accounts/Put", "accountId", externalservices.OperationIdempotent, externalservices.WithBodyField("account")),
        externalservices.GRPCRemoveWithIdempotency("DeleteAccount", "ledger.Accounts/Delete", "accountId", externalservices.OperationIdempotent),
        externalservices.GRPCRead("GetAccount", "ledger.Accounts/Get", "accountId"))
}
```
