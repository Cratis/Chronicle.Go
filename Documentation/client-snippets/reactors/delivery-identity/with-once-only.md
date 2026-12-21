```go
import (
    "context"
    "github.com/cratis/chronicle.go/reactors"
)

type WelcomeCustomerWelcomed struct {
    CustomerID string `json:"customerId"`
}

type WelcomeMail interface {
    Send(ctx context.Context, customerID string) error
}

type WelcomeReceipts interface {
    HasCompleted(ctx context.Context, delivery string) (bool, error)
    Complete(ctx context.Context, delivery string) error
}

type WelcomeMailer struct {
    mail     WelcomeMail
    receipts WelcomeReceipts
}

// SendWelcomeMail is registered with reactors.OnceOnly("SendWelcomeMail"): replay skips it,
// and the receipt protects against a repeated delivery after a failure.
func (m *WelcomeMailer) SendWelcomeMail(ctx context.Context, event WelcomeCustomerWelcomed, delivery reactors.Delivery) error {
    done, err := m.receipts.HasCompleted(ctx, delivery.ID())
    if err != nil || done {
        return err
    }
    if err := m.mail.Send(ctx, event.CustomerID); err != nil {
        return err
    }
    return m.receipts.Complete(ctx, delivery.ID())
}
```
