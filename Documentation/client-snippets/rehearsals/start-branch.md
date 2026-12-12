```go
func startSimulation(ctx context.Context, store *chronicle.EventStore, simulationID uuid.UUID) (*chronicle.Branch, error) {
    lease := branches.Lease{Duration: 48 * time.Hour, GracePeriod: 7 * 24 * time.Hour}
    return store.Branches().Start(ctx, "Simulation", branches.IDFromUUID(simulationID), lease, "what-if")
}

func keepSimulationAlive(ctx context.Context, store *chronicle.EventStore, simulationID uuid.UUID) error {
    branch, found, err := store.Branches().Get(ctx, "Simulation", branches.IDFromUUID(simulationID))
    if err != nil || !found {
        return err
    }
    switch branch.Status() {
    case branches.Active, branches.Expiring, branches.Expired:
        _, err = branch.Renew(ctx)
    }
    return err
}
```
