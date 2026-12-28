```go
func registerLedger(ctx context.Context, store *chronicle.EventStore) error {
    return store.ExternalServices().Register(ctx, "Ledger",
        externalservices.GRPC("https://ledger.example.com"),
        externalservices.AllowWrites(),
        externalservices.GRPCUpsert("PutAccount", "ledger.Accounts/Put", "accountId", externalservices.WithBodyField("account")),
        externalservices.GRPCRemove("DeleteAccount", "ledger.Accounts/Delete", "accountId"),
        externalservices.GRPCRead("GetAccount", "ledger.Accounts/Get", "accountId"))
}
```
