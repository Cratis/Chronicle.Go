```go
import (
    "time"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbJ5OrderPlaced struct {
    CustomerID string    `json:"customerId"`
    PlacedAt   time.Time `json:"placedAt"`
}

type MbJ5CustomerRegistered struct {
    Name  string `json:"name"`
    Email string `json:"email"`
}

type MbJ5CustomerProfileUpdated struct {
    PhoneNumber string `json:"phoneNumber"`
}

type MbJ5LineItemAdded struct {
    ProductID string `json:"productId"`
    Quantity  int32  `json:"quantity"`
}

type MbJ5ProductCreated struct {
    Name  string  `json:"name"`
    Price float64 `json:"price"`
}

type MbJ5ProductPriceChanged struct {
    NewPrice float64 `json:"newPrice"`
}

type MbJ5LineItemDetails struct {
    ProductID   string  `json:"productId" chronicle:"key"`
    Quantity    int32   `json:"quantity" chronicle:"set(MbJ5LineItemAdded,from=quantity)"`
    ProductName string  `json:"productName" chronicle:"join(MbJ5ProductCreated,from=name)"`
    Price       float64 `json:"price" chronicle:"join(MbJ5ProductCreated,from=price);join(MbJ5ProductPriceChanged,from=newPrice)"`
}

type MbJ5OrderDetails struct {
    OrderID       string                `json:"orderId" chronicle:"key"`
    PlacedAt      time.Time             `json:"placedAt" chronicle:"set(MbJ5OrderPlaced,from=placedAt)"`
    CustomerID    string                `json:"customerId" chronicle:"set(MbJ5OrderPlaced,from=customerId)"`
    CustomerName  string                `json:"customerName" chronicle:"join(MbJ5CustomerRegistered,on=customerId,from=name)"`
    CustomerEmail string                `json:"customerEmail" chronicle:"join(MbJ5CustomerRegistered,on=customerId,from=email)"`
    CustomerPhone string                `json:"customerPhone" chronicle:"join(MbJ5CustomerProfileUpdated,on=customerId,from=phoneNumber)"`
    Items         []MbJ5LineItemDetails `json:"items" chronicle:"children(MbJ5LineItemAdded,key=productId,identified-by=productId)"`
}

func registerMbJ5OrderDetails(registry *chronicle.Registry) (readmodels.Model[MbJ5OrderDetails], error) {
    _, err := chronicle.RegisterEvent[MbJ5OrderPlaced](registry, events.WithID("mb-j5-order-placed"))
    if err != nil {
        return readmodels.Model[MbJ5OrderDetails]{}, err
    }
    _, err = chronicle.RegisterEvent[MbJ5CustomerRegistered](registry, events.WithID("mb-j5-customer-registered"))
    if err != nil {
        return readmodels.Model[MbJ5OrderDetails]{}, err
    }
    _, err = chronicle.RegisterEvent[MbJ5CustomerProfileUpdated](registry, events.WithID("mb-j5-customer-profile-updated"))
    if err != nil {
        return readmodels.Model[MbJ5OrderDetails]{}, err
    }
    _, err = chronicle.RegisterEvent[MbJ5LineItemAdded](registry, events.WithID("mb-j5-line-item-added"))
    if err != nil {
        return readmodels.Model[MbJ5OrderDetails]{}, err
    }
    _, err = chronicle.RegisterEvent[MbJ5ProductCreated](registry, events.WithID("mb-j5-product-created"))
    if err != nil {
        return readmodels.Model[MbJ5OrderDetails]{}, err
    }
    _, err = chronicle.RegisterEvent[MbJ5ProductPriceChanged](registry, events.WithID("mb-j5-product-price-changed"))
    if err != nil {
        return readmodels.Model[MbJ5OrderDetails]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbJ5OrderDetails](registry)
    if err != nil {
        return model, err
    }
    return model, nil
}
```
