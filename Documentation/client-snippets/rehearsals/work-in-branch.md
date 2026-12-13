```go
// SimulatedPriceChanged is appended to a simulation, never to production.
type SimulatedPriceChanged struct {
    Price float64 `json:"price"`
}

func simulatePrice(ctx context.Context, store *chronicle.EventStore, simulationID uuid.UUID, productID events.SourceID, price float64) (*chronicle.Branch, error) {
    lease := branches.Lease{Duration: 4 * time.Hour, GracePeriod: 24 * time.Hour}
    branch, err := store.Branches().Start(ctx, "Simulation", branches.IDFromUUID(simulationID), lease, "pricing")
    if err != nil {
        return nil, err
    }
    simulation, err := branch.EventStore(ctx)
    if err != nil {
        return nil, err
    }
    result, err := simulation.EventLog().Append(ctx, productID, SimulatedPriceChanged{Price: price})
    if err != nil {
        return nil, err
    }
    return branch, result.Err()
}
```
