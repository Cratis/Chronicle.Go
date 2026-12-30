```go
import (
    "time"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type DecSetPropsCustomer struct {
    Name  string `json:"name"`
    Email string `json:"email"`
}

type DecSetPropsAccountOpened struct {
    Number    string            `json:"number"`
    Owner     DecSetPropsCustomer `json:"owner"`
    Timestamp time.Time         `json:"timestamp"`
}

type DecSetPropsMoneyDeposited struct {
    Amount    float64   `json:"amount"`
    Timestamp time.Time `json:"timestamp"`
}

func registerSetPropertiesEvents(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[DecSetPropsAccountOpened](registry, events.WithID("dec-set-props-account-opened")); err != nil {
        return err
    }
    _, err := chronicle.RegisterEvent[DecSetPropsMoneyDeposited](registry, events.WithID("dec-set-props-money-deposited"))
    return err
}
```
