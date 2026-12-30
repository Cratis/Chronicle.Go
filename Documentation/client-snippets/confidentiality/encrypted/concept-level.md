```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/compliance"
)

type PartnerApiKey string

type PartnerIntegrationConfiguredWithKey struct {
    ApiKey PartnerApiKey `json:"apiKey"`
}

func registerPartnerIntegrationConfiguredWithKey(registry *chronicle.Registry) error {
    _, err := chronicle.RegisterEvent[PartnerIntegrationConfiguredWithKey](registry, events.WithID("partner-integration-configured-with-key"),
        events.WithProtection(compliance.For[PartnerApiKey](compliance.Classification{Encrypted: true})))
    return err
}
```
