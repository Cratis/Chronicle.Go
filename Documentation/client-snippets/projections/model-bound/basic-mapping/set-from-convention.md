```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbConvUserRegisteredForProfile struct {
    Name  string `json:"name"`
    Email string `json:"email"`
}

type MbConvUserProfile struct {
    ID    string `json:"id" chronicle:"key"`
    Name  string `json:"name"`
    Email string `json:"email"`
}

func registerMbConvUserProfile(registry *chronicle.Registry) (readmodels.Model[MbConvUserProfile], error) {
    if _, err := chronicle.RegisterEvent[MbConvUserRegisteredForProfile](registry, events.WithID("mb-conv-user-registered-for-profile")); err != nil {
        return readmodels.Model[MbConvUserProfile]{}, err
    }
    return chronicle.RegisterReadModel[MbConvUserProfile](registry)
}
```
