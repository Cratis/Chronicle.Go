```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbCvMultiUserProfileCreated struct {
    Name  string `json:"name"`
    Email string `json:"email"`
}

type MbCvMultiUserProfileUpdated struct {
    Name  string `json:"name"`
    Email string `json:"email"`
    Phone string `json:"phone"`
}

type MbCvMultiUserProfile struct {
    ID    string `json:"id" chronicle:"key"`
    Name  string `json:"name"`
    Email string `json:"email"`
    Phone string `json:"phone"`
}

func registerMbCvMultiUserProfile(registry *chronicle.Registry) (readmodels.Model[MbCvMultiUserProfile], error) {
    userProfileCreated, err := chronicle.RegisterEvent[MbCvMultiUserProfileCreated](registry, events.WithID("mb-cv-multi-user-profile-created"))
    if err != nil {
        return readmodels.Model[MbCvMultiUserProfile]{}, err
    }
    userProfileUpdated, err := chronicle.RegisterEvent[MbCvMultiUserProfileUpdated](registry, events.WithID("mb-cv-multi-user-profile-updated"))
    if err != nil {
        return readmodels.Model[MbCvMultiUserProfile]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbCvMultiUserProfile](registry)
    if err != nil {
        return model, err
    }
    return model, registry.AddProjection(projections.ModelBound(model,
        projections.FromEvent(userProfileCreated),
        projections.FromEvent(userProfileUpdated)))
}
```
