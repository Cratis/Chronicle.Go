```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/chronicletest"
    "testing"
    "os"
)

type TrmFlProductCreated struct {
    Name string `json:"name"`
}

type TrmFlStockAdjusted struct {
    NewStock int32 `json:"newStock"`
}

type TrmFlProductView struct {
    ID    string `json:"id" chronicle:"key"`
    Name  string `json:"name"`
    Stock int32  `json:"stock"`
}

func TestTrmFl(t *testing.T) {
    registry := chronicle.NewRegistry()
    created, err := chronicle.RegisterEvent[TrmFlProductCreated](registry, events.WithID("trm-fl-product-created"))
    if err != nil {
        t.Fatal(err)
    }
    adjusted, err := chronicle.RegisterEvent[TrmFlStockAdjusted](registry, events.WithID("trm-fl-stock-adjusted"))
    if err != nil {
        t.Fatal(err)
    }
    model, err := chronicle.RegisterReadModel[TrmFlProductView](registry)
    if err != nil {
        t.Fatal(err)
    }
    builder := projections.NewBuilder("trm-fl-product-view", model)
    projections.From(builder, created, nil)
    projections.From(builder, adjusted, func(from *projections.FromBuilder[TrmFlProductView, TrmFlStockAdjusted]) {
        projections.Map(from, projections.Path[TrmFlProductView, int32]("stock"), projections.Path[TrmFlStockAdjusted, int32]("newStock"))
    })
    declaration, err := builder.Build()
    if err != nil {
        t.Fatal(err)
    }
    if err := registry.AddProjection(declaration); err != nil {
        t.Fatal(err)
    }
    // Projection evaluation belongs to the kernel, so this scenario runs against a development kernel.
    scenario := chronicletest.NewReadModelScenario[TrmFlProductView](t, chronicletest.Config{Registry: registry, Engine: chronicletest.Kernel, ConnectionString: os.Getenv("CHRONICLE_INTEGRATION_CONNECTION_STRING"), Development: true})
    ctx := context.Background()

    if err := scenario.Given(ctx, "product-1", TrmFlProductCreated{Name: "Widget"}, TrmFlStockAdjusted{NewStock: 100}); err != nil {
        t.Fatal(err)
    }
    instance, err := scenario.Instance(ctx)
    if err != nil {
        t.Fatal(err)
    }
    if instance.Value.Name != "Widget" || instance.Value.Stock != 100 {
        t.Fatalf("unexpected instance %+v", instance.Value)
    }
}
```
