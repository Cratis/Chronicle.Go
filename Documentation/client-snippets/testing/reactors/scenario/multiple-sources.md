```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/chronicletest"
    "testing"
)

type TrsETenantActivated struct {
    TenantID string `json:"tenantId"`
}

type TrsETenantSyncRequested struct {
    TenantID string `json:"tenantId"`
}

type TrsEReactor struct{}

func (*TrsEReactor) TenantActivated(event TrsETenantActivated) TrsETenantSyncRequested {
    return TrsETenantSyncRequested{TenantID: event.TenantID}
}

func TestTrsE(t *testing.T) {
    registry := chronicle.NewRegistry()
    if _, err := chronicle.RegisterEvent[TrsETenantActivated](registry, events.WithID("trs-e-tenant-activated")); err != nil {
        t.Fatal(err)
    }
    if _, err := chronicle.RegisterEvent[TrsETenantSyncRequested](registry, events.WithID("trs-e-tenant-sync-requested")); err != nil {
        t.Fatal(err)
    }
    if err := chronicle.RegisterReactor[*TrsEReactor](registry, func() *TrsEReactor { return &TrsEReactor{} }); err != nil {
        t.Fatal(err)
    }
    scenario := chronicletest.NewReactorScenario[*TrsEReactor](t, chronicletest.Config{Registry: registry})
    ctx := context.Background()
    if err := scenario.Given(ctx, "tenant-1", TrsETenantActivated{TenantID: "tenant-1"}); err != nil {
        t.Fatal(err)
    }
    if err := scenario.Given(ctx, "tenant-2", TrsETenantActivated{TenantID: "tenant-2"}); err != nil {
        t.Fatal(err)
    }
    for _, tenant := range []string{"tenant-1", "tenant-2"} {
        chronicletest.ShouldHaveProduced[TrsETenantSyncRequested](t, scenario.Produced(),
            func(request TrsETenantSyncRequested) bool { return request.TenantID == tenant })
    }
}
```
