```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/compliance"
)

type PartnerApiKeyScoped string      // one key per partner (the default, subject scope)
type PartnerWebhookSecret string    // one key for every partner in the namespace
type LicenseToken string            // one key for the whole installation

type ScopeExamplesConfigured struct {
    ApiKey        PartnerApiKeyScoped  `json:"apiKey"`
    WebhookSecret PartnerWebhookSecret `json:"webhookSecret"`
    License       LicenseToken         `json:"license"`
}

func registerScopeExamplesConfigured(registry *chronicle.Registry) error {
    _, err := chronicle.RegisterEvent[ScopeExamplesConfigured](registry, events.WithID("scope-examples-configured"),
        events.WithProtection(
            compliance.For[PartnerApiKeyScoped](compliance.Classification{Encrypted: true}),
            compliance.For[PartnerWebhookSecret](compliance.Classification{Encrypted: true, Scope: compliance.Namespace}),
            compliance.For[LicenseToken](compliance.Classification{Encrypted: true, Scope: compliance.Global})))
    return err
}
```
