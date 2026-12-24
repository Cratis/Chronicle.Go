```go
import (
    "github.com/cratis/chronicle.go/seeding"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type EvtStreamRoutedOfficeOpened struct {
    City string `json:"city"`
}

type EvtStreamRoutedSeeder struct{}

func (EvtStreamRoutedSeeder) Seed(builder *seeding.Builder) error {
    seeding.For(builder.WithStream("Offices", "office-1"), "company-123", EvtStreamRoutedOfficeOpened{City: "Oslo"})
    seeding.For(builder.ForNamespace("tenant-a").WithStream("Offices", "office-2"), "company-123", EvtStreamRoutedOfficeOpened{City: "Bergen"})
    return nil
}

func registerEvtStreamRoutedSeeder(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[EvtStreamRoutedOfficeOpened](registry, events.WithID("evt-stream-routed-office-opened")); err != nil {
        return err
    }
    return chronicle.RegisterSeeder(registry, EvtStreamRoutedSeeder{})
}
```
