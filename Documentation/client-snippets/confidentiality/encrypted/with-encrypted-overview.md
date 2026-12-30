```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/compliance"
)

type SecurityOverviewPartnerApiKey string

type SecurityOverviewPartnerIntegrationConfigured struct {
    ApiKey SecurityOverviewPartnerApiKey `json:"apiKey"`
}

func registerSecurityOverviewPartnerIntegrationConfigured(registry *chronicle.Registry) error {
    _, err := chronicle.RegisterEvent[SecurityOverviewPartnerIntegrationConfigured](registry, events.WithID("security-overview-partner-integration-configured"),
        events.WithProtection(compliance.For[SecurityOverviewPartnerApiKey](compliance.Classification{Encrypted: true})))
    return err
}
```
