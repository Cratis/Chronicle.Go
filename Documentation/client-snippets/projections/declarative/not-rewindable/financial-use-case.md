```go
import (
    "time"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type DecNRFinPaymentProcessed struct {
    PaymentID string  `json:"paymentID"`
    Amount    float64 `json:"amount"`
}

type DecNRFinLedgerEntry struct {
    ID              string    `json:"id" chronicle:"key"`
    RecordedAt      time.Time `json:"recordedAt"`
    TransactionType string    `json:"transactionType"`
}

func decNRFinLedgerEntry(
    model readmodels.Model[DecNRFinLedgerEntry],
    paymentProcessed events.Type[DecNRFinPaymentProcessed],
) (projections.Declaration, error) {
    builder := projections.NewBuilder("not-rewindable-financial-use-case", model,
        projections.NotRewindable())
    projections.Every(builder, func(every *projections.EveryBuilder[DecNRFinLedgerEntry]) {
        projections.EveryContext(every, projections.Path[DecNRFinLedgerEntry, time.Time]("recordedAt"), "occurred")
    })
    projections.From(builder, paymentProcessed, func(from *projections.FromBuilder[DecNRFinLedgerEntry, DecNRFinPaymentProcessed]) {
        projections.Value(from, projections.Path[DecNRFinLedgerEntry, string]("transactionType"), "PAYMENT")
    })
    return builder.Build()
}
```
