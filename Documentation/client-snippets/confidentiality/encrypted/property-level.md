```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type PartnerIntegrationConfigured struct {
    ApiKey      string `json:"apiKey" chronicle:"encrypted"`
    PartnerName string `json:"partnerName"`
}

func registerPartnerIntegrationConfigured(registry *chronicle.Registry) error {
    // When this event is written, ApiKey is encrypted. PartnerName is stored as plaintext.
    _, err := chronicle.RegisterEvent[PartnerIntegrationConfigured](registry, events.WithID("partner-integration-configured"))
    return err
}
```
