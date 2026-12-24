```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbClrNContractSigned struct {
    Title       string `json:"title"`
    NoticeGiven string `json:"noticeGiven"`
}

type MbClrNNoticeWithdrawn struct{}

type MbClrNContractEnded struct{}

type MbClrNContract struct {
    Title       string  `json:"title"`
    NoticeGiven *string `json:"noticeGiven" chronicle:"clear(MbClrNNoticeWithdrawn)"`
}

type MbClrNEmployee struct {
    ID       string          `json:"id" chronicle:"key"`
    Contract *MbClrNContract `json:"contract" chronicle:"nested;clear(MbClrNContractEnded)"`
}

func registerMbClrNEmployee(registry *chronicle.Registry) (readmodels.Model[MbClrNEmployee], error) {
    contractSigned, err := chronicle.RegisterEvent[MbClrNContractSigned](registry, events.WithID("mb-clr-n-contract-signed"))
    if err != nil {
        return readmodels.Model[MbClrNEmployee]{}, err
    }
    noticeWithdrawn, err := chronicle.RegisterEvent[MbClrNNoticeWithdrawn](registry, events.WithID("mb-clr-n-notice-withdrawn"))
    if err != nil {
        return readmodels.Model[MbClrNEmployee]{}, err
    }
    _, err = chronicle.RegisterEvent[MbClrNContractEnded](registry, events.WithID("mb-clr-n-contract-ended"))
    if err != nil {
        return readmodels.Model[MbClrNEmployee]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbClrNEmployee](registry)
    if err != nil {
        return model, err
    }
    return model, registry.AddProjection(projections.ModelBound(model,
        projections.FromEvent(contractSigned),
        projections.WithNodes(projections.Node[MbClrNContract](projections.FromEvent(contractSigned), projections.FromEvent(noticeWithdrawn)))))
}
```
