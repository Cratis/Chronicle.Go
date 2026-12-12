```go
func acceptSimulation(ctx context.Context, store *chronicle.EventStore, simulationID uuid.UUID, accepted []events.SequenceNumber) error {
    branch, found, err := store.Branches().Get(ctx, "Simulation", branches.IDFromUUID(simulationID))
    if err != nil {
        return err
    }
    if !found {
        return branches.ErrNotFound
    }
    _, err = branch.Merge(ctx, accepted...)
    return err
}

func promoteStaging(ctx context.Context, store *chronicle.EventStore) error {
    return store.Branches().MergeRehearsal(ctx, "Staging")
}
```
