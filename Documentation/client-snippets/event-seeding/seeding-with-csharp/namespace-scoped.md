```go
import (
    "github.com/cratis/chronicle.go/seeding"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type EvtSeedingProductCreated struct {
    Name  string  `json:"name"`
    Price float64 `json:"price"`
}

type EvtSeedingOrganizationCreated struct {
    Name string `json:"name"`
}

type EvtSeedingBillingSetUp struct {
    BillingEmail string `json:"billingEmail"`
}

type EvtSeedingTenantSeeding struct{}

func (EvtSeedingTenantSeeding) Seed(builder *seeding.Builder) error {
    // Global seed data: applied to every namespace.
    seeding.For(builder, "product-1", EvtSeedingProductCreated{Name: "Laptop", Price: 1299.00})

    // Seed data for one namespace only.
    tenantA := builder.ForNamespace("tenant-a")
    seeding.For(tenantA, "org-1", EvtSeedingOrganizationCreated{Name: "Acme Corp"})
    seeding.For(tenantA, "org-1", EvtSeedingBillingSetUp{BillingEmail: "billing@acme.example"})
    return nil
}

func registerEvtSeedingTenantSeeding(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[EvtSeedingProductCreated](registry, events.WithID("evt-seeding-product-created")); err != nil {
        return err
    }
    if _, err := chronicle.RegisterEvent[EvtSeedingOrganizationCreated](registry, events.WithID("evt-seeding-organization-created")); err != nil {
        return err
    }
    if _, err := chronicle.RegisterEvent[EvtSeedingBillingSetUp](registry, events.WithID("evt-seeding-billing-set-up")); err != nil {
        return err
    }
    return chronicle.RegisterSeeder(registry, EvtSeedingTenantSeeding{})
}
```
