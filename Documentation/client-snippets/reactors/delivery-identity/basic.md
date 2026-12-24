```go
import (
    "context"
    "github.com/cratis/chronicle.go/reactors"
)

type IdempotentPaymentDue struct {
    OrderID string  `json:"orderId"`
    Amount  float64 `json:"amount"`
}

type IdempotentPaymentGateway interface {
    Charge(ctx context.Context, orderID string, amount float64) error
}

// Your storage, not Chronicle's. One row per completed delivery, keyed by its identity.
type DeliveryReceipts interface {
    HasCompleted(ctx context.Context, delivery string) (bool, error)
    Complete(ctx context.Context, delivery string) error
}

type IdempotentBilling struct {
    payments IdempotentPaymentGateway
    receipts DeliveryReceipts
}

func (b *IdempotentBilling) PaymentDue(ctx context.Context, event IdempotentPaymentDue, delivery reactors.Delivery) error {
    // A delivery can be repeated after a failure: skip work that already completed.
    done, err := b.receipts.HasCompleted(ctx, delivery.ID())
    if err != nil || done {
        return err
    }
    if err := b.payments.Charge(ctx, event.OrderID, event.Amount); err != nil {
        return err
    }
    return b.receipts.Complete(ctx, delivery.ID())
}
```
