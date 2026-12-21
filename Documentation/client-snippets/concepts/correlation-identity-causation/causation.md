```go
import (
    "time"
    "context"
    "github.com/cratis/chronicle.go/metadata"
)

func recordPlaceOrder(ctx context.Context, orderID string) context.Context {
    return metadata.WithCausation(ctx, metadata.Causation{
        Occurred:   time.Now(),
        Type:       "MyApp.Commands.PlaceOrder",
        Properties: map[string]string{"orderId": orderID},
    })
}
```
