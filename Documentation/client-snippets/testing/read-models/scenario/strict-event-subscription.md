```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/chronicletest"
    "testing"
    "errors"
    "os"
)

type TrmStrictOrderOpened struct {
    OrderID string `json:"orderId"`
}

type TrmStrictUnrelated struct {
    Note string `json:"note"`
}

type TrmStrictOrderSummary struct {
    ID      string `json:"id" chronicle:"key"`
    OrderID string `json:"orderId" chronicle:"set(TrmStrictOrderOpened,from=orderId)"`
}

func TestStrictEventSubscription(t *testing.T) {
    registry := chronicle.NewRegistry()
    if _, err := chronicle.RegisterEvent[TrmStrictOrderOpened](registry, events.WithID("trm-strict-order-opened")); err != nil {
        t.Fatal(err)
    }
    if _, err := chronicle.RegisterEvent[TrmStrictUnrelated](registry, events.WithID("trm-strict-unrelated")); err != nil {
        t.Fatal(err)
    }
    if _, err := chronicle.RegisterReadModel[TrmStrictOrderSummary](registry); err != nil {
        t.Fatal(err)
    }
    scenario := chronicletest.NewReadModelScenario[TrmStrictOrderSummary](t, chronicletest.Config{Registry: registry, Engine: chronicletest.Kernel, ConnectionString: os.Getenv("CHRONICLE_INTEGRATION_CONNECTION_STRING"), Development: true},
        chronicletest.ReadModelOptions[TrmStrictOrderSummary]{StrictEventSubscription: true})
    ctx := context.Background()

    if err := scenario.Given(ctx, "order-1", TrmStrictOrderOpened{OrderID: "order-1"}); err != nil {
        t.Fatal(err)
    }
    // Seeding an event the projection does not subscribe to is reported before it is appended.
    if err := scenario.Given(ctx, "order-1", TrmStrictUnrelated{Note: "ignored"}); !errors.Is(err, chronicletest.ErrUnsubscribedEventSeeded) {
        t.Fatalf("expected an unsubscribed event error, got %v", err)
    }
}
```
