```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
)

type ReleasingPiiSupportTicketOpened struct {
    CustomerID    string `json:"customerId"`
    RequesterName string `json:"requesterName"`
}

type ReleasingPiiSupportTicket struct {
    ID            string `json:"id" chronicle:"key"`
    CustomerID    string `json:"customerId" chronicle:"subject"`
    RequesterName string `json:"requesterName" chronicle:"pii"`
}

type ReleasingPiiSupportTicketReducer struct{}

func (ReleasingPiiSupportTicketReducer) Opened(event ReleasingPiiSupportTicketOpened, _ *ReleasingPiiSupportTicket, ec events.Context) *ReleasingPiiSupportTicket {
    return &ReleasingPiiSupportTicket{ID: string(ec.SourceID), CustomerID: event.CustomerID, RequesterName: event.RequesterName}
}

func registerReleasingPiiSupportTickets(registry *chronicle.Registry) (readmodels.Model[ReleasingPiiSupportTicket], error) {
    if _, err := chronicle.RegisterEvent[ReleasingPiiSupportTicketOpened](registry, events.WithID("releasing-pii-support-ticket-opened")); err != nil {
        return readmodels.Model[ReleasingPiiSupportTicket]{}, err
    }
    model, err := chronicle.RegisterReadModel[ReleasingPiiSupportTicket](registry)
    if err != nil {
        return model, err
    }
    return model, chronicle.RegisterReducer[ReleasingPiiSupportTicketReducer](registry, model, func() ReleasingPiiSupportTicketReducer { return ReleasingPiiSupportTicketReducer{} })
}
```
