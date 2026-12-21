```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/chronicletest"
    "testing"
    "os"
)

type TrmMbProductCreated struct {
    Name string `json:"name"`
}

type TrmMbStockAdjusted struct {
    NewStock int32 `json:"newStock"`
}

type TrmMbProductView struct {
    ID    string `json:"id" chronicle:"key"`
    Name  string `json:"name" chronicle:"set(TrmMbProductCreated,from=name)"`
    Stock int32  `json:"stock" chronicle:"set(TrmMbStockAdjusted,from=newStock)"`
}

func TestTrmMb(t *testing.T) {
    registry := chronicle.NewRegistry()
    if _, err := chronicle.RegisterEvent[TrmMbProductCreated](registry, events.WithID("trm-mb-product-created")); err != nil {
        t.Fatal(err)
    }
    if _, err := chronicle.RegisterEvent[TrmMbStockAdjusted](registry, events.WithID("trm-mb-stock-adjusted")); err != nil {
        t.Fatal(err)
    }
    if _, err := chronicle.RegisterReadModel[TrmMbProductView](registry); err != nil {
        t.Fatal(err)
    }
    // Projection evaluation belongs to the kernel, so this scenario runs against a development kernel.
    scenario := chronicletest.NewReadModelScenario[TrmMbProductView](t, chronicletest.Config{Registry: registry, Engine: chronicletest.Kernel, ConnectionString: os.Getenv("CHRONICLE_INTEGRATION_CONNECTION_STRING"), Development: true})
    ctx := context.Background()

    if err := scenario.Given(ctx, "product-1", TrmMbProductCreated{Name: "Widget"}, TrmMbStockAdjusted{NewStock: 100}); err != nil {
        t.Fatal(err)
    }
    instance, err := scenario.Instance(ctx)
    if err != nil || instance.Value.Stock != 100 {
        t.Fatalf("unexpected instance %+v (%v)", instance.Value, err)
    }
}
```
