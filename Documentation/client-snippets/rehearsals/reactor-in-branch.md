```go
// QuoteRequested asks for a quote.
type QuoteRequested struct {
    Amount float64 `json:"amount"`
}

func registerQuoteCalculator(registry *chronicle.Registry) error {
    return chronicle.RegisterReactorHandler(registry, "quote-calculator",
        func(ctx context.Context, event QuoteRequested) error {
            return nil
        },
        reactors.RunsInBranch("Simulation"))
}
```
