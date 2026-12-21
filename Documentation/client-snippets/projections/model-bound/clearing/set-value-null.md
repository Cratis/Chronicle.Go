```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbClrVInvoiceIssued struct {
    Reference string `json:"reference"`
}

type MbClrVInvoiceVoided struct{}

type MbClrVInvoice struct {
    ID        string  `json:"id" chronicle:"key"`
    Reference *string `json:"reference" chronicle:"value(MbClrVInvoiceVoided,value=null)"`
}

func registerMbClrVInvoice(registry *chronicle.Registry) (readmodels.Model[MbClrVInvoice], error) {
    invoiceIssued, err := chronicle.RegisterEvent[MbClrVInvoiceIssued](registry, events.WithID("mb-clr-v-invoice-issued"))
    if err != nil {
        return readmodels.Model[MbClrVInvoice]{}, err
    }
    _, err = chronicle.RegisterEvent[MbClrVInvoiceVoided](registry, events.WithID("mb-clr-v-invoice-voided"))
    if err != nil {
        return readmodels.Model[MbClrVInvoice]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbClrVInvoice](registry)
    if err != nil {
        return model, err
    }
    return model, registry.AddProjection(projections.ModelBound(model,
        projections.FromEvent(invoiceIssued)))
}
```
