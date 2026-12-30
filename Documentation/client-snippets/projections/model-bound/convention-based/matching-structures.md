```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbCvStructCustomerRegistered struct {
    FirstName       string            `json:"firstName"`
    LastName        string            `json:"lastName"`
    BillingAddress  MbCvStructAddress `json:"billingAddress"`
    ShippingAddress MbCvStructAddress `json:"shippingAddress"`
}

type MbCvStructOrderCreated struct {
    CustomerEmail string               `json:"customerEmail"`
    Items         []MbCvStructLineItem `json:"items"`
    Tags          []string             `json:"tags"`
}

type MbCvStructAddress struct {
    Street     string `json:"street"`
    City       string `json:"city"`
    PostalCode string `json:"postalCode"`
}

type MbCvStructLineItem struct {
    ProductName string  `json:"productName"`
    UnitPrice   float64 `json:"unitPrice"`
    Quantity    int32   `json:"quantity"`
}

type MbCvStructCustomer struct {
    ID              string            `json:"id" chronicle:"key"`
    FirstName       string            `json:"firstName"`
    LastName        string            `json:"lastName"`
    BillingAddress  MbCvStructAddress `json:"billingAddress"`
    ShippingAddress MbCvStructAddress `json:"shippingAddress"`
}

type MbCvStructOrder struct {
    ID            string               `json:"id" chronicle:"key"`
    CustomerEmail string               `json:"customerEmail"`
    Items         []MbCvStructLineItem `json:"items"`
    Tags          []string             `json:"tags"`
}

func registerMbCvStructCustomer(registry *chronicle.Registry) (readmodels.Model[MbCvStructCustomer], error) {
    customerRegistered, err := chronicle.RegisterEvent[MbCvStructCustomerRegistered](registry, events.WithID("mb-cv-struct-customer-registered"))
    if err != nil {
        return readmodels.Model[MbCvStructCustomer]{}, err
    }
    _, err = chronicle.RegisterEvent[MbCvStructOrderCreated](registry, events.WithID("mb-cv-struct-order-created"))
    if err != nil {
        return readmodels.Model[MbCvStructCustomer]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbCvStructCustomer](registry)
    if err != nil {
        return model, err
    }
    return model, registry.AddProjection(projections.ModelBound(model,
        projections.FromEvent(customerRegistered)))
}
```
