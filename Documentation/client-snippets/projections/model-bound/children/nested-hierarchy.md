```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbChNestOrganizationCreated struct {
    Name string `json:"name"`
}

type MbChNestDepartmentAdded struct {
    ID   string `json:"id"`
    Name string `json:"name"`
}

type MbChNestDepartmentRenamed struct {
    ID      string `json:"id"`
    NewName string `json:"newName"`
}

type MbChNestTeamAdded struct {
    ID           string `json:"id"`
    DepartmentID string `json:"departmentId"`
    Name         string `json:"name"`
}

type MbChNestTeamRenamed struct {
    ID      string `json:"id"`
    NewName string `json:"newName"`
}

type MbChNestTeam struct {
    ID   string `json:"id" chronicle:"key"`
    Name string `json:"name" chronicle:"set(MbChNestTeamAdded,from=name);join(MbChNestTeamRenamed,on=id,from=newName)"`
}

type MbChNestDepartment struct {
    ID    string         `json:"id" chronicle:"key"`
    Name  string         `json:"name" chronicle:"set(MbChNestDepartmentAdded,from=name);join(MbChNestDepartmentRenamed,on=id,from=newName)"`
    Teams []MbChNestTeam `json:"teams" chronicle:"children(MbChNestTeamAdded,key=id,identified-by=id,parent-key=departmentId)"`
}

type MbChNestOrganization struct {
    ID          string               `json:"id" chronicle:"key"`
    Name        string               `json:"name" chronicle:"set(MbChNestOrganizationCreated,from=name)"`
    Departments []MbChNestDepartment `json:"departments" chronicle:"children(MbChNestDepartmentAdded,key=id,identified-by=id)"`
}

func registerMbChNestOrganization(registry *chronicle.Registry) (readmodels.Model[MbChNestOrganization], error) {
    _, err := chronicle.RegisterEvent[MbChNestOrganizationCreated](registry, events.WithID("mb-ch-nest-organization-created"))
    if err != nil {
        return readmodels.Model[MbChNestOrganization]{}, err
    }
    _, err = chronicle.RegisterEvent[MbChNestDepartmentAdded](registry, events.WithID("mb-ch-nest-department-added"))
    if err != nil {
        return readmodels.Model[MbChNestOrganization]{}, err
    }
    _, err = chronicle.RegisterEvent[MbChNestDepartmentRenamed](registry, events.WithID("mb-ch-nest-department-renamed"))
    if err != nil {
        return readmodels.Model[MbChNestOrganization]{}, err
    }
    _, err = chronicle.RegisterEvent[MbChNestTeamAdded](registry, events.WithID("mb-ch-nest-team-added"))
    if err != nil {
        return readmodels.Model[MbChNestOrganization]{}, err
    }
    _, err = chronicle.RegisterEvent[MbChNestTeamRenamed](registry, events.WithID("mb-ch-nest-team-renamed"))
    if err != nil {
        return readmodels.Model[MbChNestOrganization]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbChNestOrganization](registry)
    if err != nil {
        return model, err
    }
    return model, nil
}
```
