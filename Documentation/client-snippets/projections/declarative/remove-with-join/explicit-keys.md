```go
import (
    "time"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type DecRWJExplicitEmployeeHired struct {
    Name string `json:"name"`
}

type DecRWJExplicitEmployeeAssignedToProject struct {
    EmployeeID string `json:"employeeID"`
    ProjectID  string `json:"projectID"`
}

type DecRWJExplicitProjectCreated struct {
    Name string `json:"name"`
}

type DecRWJExplicitProjectCancelled struct {
    ProjectID string `json:"projectID"`
}

type DecRWJExplicitEmployeeProject struct {
    ProjectID  string    `json:"projectID"`
    Name       string    `json:"name"`
    AssignedAt time.Time `json:"assignedAt"`
}

type DecRWJExplicitEmployee struct {
    ID       string                          `json:"id" chronicle:"key"`
    Name     string                          `json:"name"`
    Projects []DecRWJExplicitEmployeeProject `json:"projects"`
}

func decRWJExplicitEmployee(
    model readmodels.Model[DecRWJExplicitEmployee],
    employeeHired events.Type[DecRWJExplicitEmployeeHired],
    employeeAssignedToProject events.Type[DecRWJExplicitEmployeeAssignedToProject],
    projectCreated events.Type[DecRWJExplicitProjectCreated],
    projectCancelled events.Type[DecRWJExplicitProjectCancelled],
) (projections.Declaration, error) {
    builder := projections.NewBuilder("remove-with-join-explicit", model)
    projections.From(builder, employeeHired, nil)
    projections.Children(builder, projections.Path[DecRWJExplicitEmployee, []DecRWJExplicitEmployeeProject]("projects"), func(child *projections.Builder[DecRWJExplicitEmployeeProject]) {
        projections.From(child, employeeAssignedToProject, func(from *projections.FromBuilder[DecRWJExplicitEmployeeProject, DecRWJExplicitEmployeeAssignedToProject]) {
            projections.Context(from, projections.Path[DecRWJExplicitEmployeeProject, time.Time]("assignedAt"), "occurred")
        },
            projections.UsingParentKey(projections.Path[DecRWJExplicitEmployeeAssignedToProject, string]("employeeId")),
            projections.UsingKey(projections.Path[DecRWJExplicitEmployeeAssignedToProject, string]("projectId")))
        projections.Join(child, projectCreated, projections.Path[DecRWJExplicitEmployeeProject, string]("projectId"), nil)
        child.Configure(projections.RemovedWithJoin(projectCancelled, projections.UsingKey(projections.Path[DecRWJExplicitProjectCancelled, string]("projectId"))))
    }, projections.IdentifiedBy(projections.Path[DecRWJExplicitEmployeeProject, string]("projectId")))
    return builder.Build()
}
```
