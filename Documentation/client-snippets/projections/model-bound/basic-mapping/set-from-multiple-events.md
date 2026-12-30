```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbMultiAccountOpenedForRename struct {
    AccountName string `json:"accountName"`
}

type MbMultiAccountRenamedForRename struct {
    NewName string `json:"newName"`
}

type MbMultiRenameableAccount struct {
    ID   string `json:"id" chronicle:"key"`
    Name string `json:"name" chronicle:"set(MbMultiAccountOpenedForRename,from=accountName);set(MbMultiAccountRenamedForRename,from=newName)"`
}

func registerMbMultiRenameableAccount(registry *chronicle.Registry) (readmodels.Model[MbMultiRenameableAccount], error) {
    if _, err := chronicle.RegisterEvent[MbMultiAccountOpenedForRename](registry, events.WithID("mb-multi-account-opened-for-rename")); err != nil {
        return readmodels.Model[MbMultiRenameableAccount]{}, err
    }
    if _, err := chronicle.RegisterEvent[MbMultiAccountRenamedForRename](registry, events.WithID("mb-multi-account-renamed-for-rename")); err != nil {
        return readmodels.Model[MbMultiRenameableAccount]{}, err
    }
    return chronicle.RegisterReadModel[MbMultiRenameableAccount](registry)
}
```
