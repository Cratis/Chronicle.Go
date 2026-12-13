```go
func registerRehearsals(ctx context.Context, store *chronicle.EventStore) error {
    return store.Branches().RegisterRehearsal(ctx, "Staging", false)
}
```
