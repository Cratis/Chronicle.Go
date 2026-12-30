```go
import (
    "github.com/cratis/chronicle.go/captures"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type CapturesIndexCustomerChanged struct {
    FirstName string `json:"firstName"`
    LastName  string `json:"lastName"`
}

type CapturesIndexBillingAddressChanged struct {
    Street string `json:"street"`
}

type CapturesIndexItemAdded struct {
    LineNumber string `json:"lineNumber"`
}

// This shows the authoring syntax, not an executable capture: the engine rejects map, nested and
// children constructs during validation.
func defineCustomerCapture(registry *chronicle.Registry) (captures.Definition, error) {
    customerChanged, err := chronicle.RegisterEvent[CapturesIndexCustomerChanged](registry, events.WithID("CustomerChanged"))
    if err != nil {
        return captures.Definition{}, err
    }
    billingChanged, err := chronicle.RegisterEvent[CapturesIndexBillingAddressChanged](registry, events.WithID("BillingAddressChanged"))
    if err != nil {
        return captures.Definition{}, err
    }
    itemAdded, err := chronicle.RegisterEvent[CapturesIndexItemAdded](registry, events.WithID("ItemAdded"))
    if err != nil {
        return captures.Definition{}, err
    }
    return new(captures.Builder).
        From(captures.API("CustomersApi", "", "5m")).
        Key("customerId").
        Map(
            captures.Rename("fornavn", "fullName"),
            captures.Translate("status", "status", captures.Translation{From: "aktiv", To: "active"}, captures.Translation{From: "inaktiv", To: "inactive"})).
        Append(captures.Append(customerChanged, captures.AnyOf("firstName", "lastName"), map[string]string{"FirstName": "$.firstName"})).
        Nested("billingAddress", captures.NewScope(
            []captures.Mapping{captures.Rename("fakturaAdresse.gate", "street")},
            captures.Append(billingChanged, captures.PropertyChanges("street"), map[string]string{"Street": "$.street"}))).
        Children("lineItems", "lineNumber", captures.NewScope(nil,
            captures.Append(itemAdded, captures.Added(), map[string]string{"LineNumber": "$.lineNumber"}))).
        Build("CustomerCapture")
}
```
