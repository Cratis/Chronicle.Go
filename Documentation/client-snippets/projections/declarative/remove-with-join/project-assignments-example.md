```go
import (
    "time"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type DecRWJProjDeveloperOnboarded struct {
    Name   string   `json:"name"`
    Skills []string `json:"skills"`
}

type DecRWJProjDeveloperAssignedToProject struct {
    DeveloperID string `json:"developerID"`
    ProjectID   string `json:"projectID"`
    Role        string `json:"role"`
    Allocation  int32  `json:"allocation"`
}

type DecRWJProjDeveloperUnassignedFromProject struct {
    DeveloperID string `json:"developerID"`
    ProjectID   string `json:"projectID"`
}

type DecRWJProjProjectInitiated struct {
    ProjectName string    `json:"projectName"`
    Priority    string    `json:"priority"`
    Deadline    time.Time `json:"deadline"`
}

type DecRWJProjProjectCancelled struct{}

type DecRWJProjProjectCompleted struct{}

type DecRWJProjProjectAssignment struct {
    ProjectID   string    `json:"projectID"`
    ProjectName string    `json:"projectName"`
    Priority    string    `json:"priority"`
    Deadline    time.Time `json:"deadline"`
    AssignedAt  time.Time `json:"assignedAt"`
    Role        string    `json:"role"`
    Allocation  int32     `json:"allocation"`
}

type DecRWJProjDeveloperProfile struct {
    ID              string                        `json:"id" chronicle:"key"`
    DeveloperID     string                        `json:"developerID"`
    Name            string                        `json:"name"`
    Skills          []string                      `json:"skills"`
    OnboardedAt     time.Time                     `json:"onboardedAt"`
    CurrentProjects []DecRWJProjProjectAssignment `json:"currentProjects"`
}

func decRWJProjDeveloperProfile(
    model readmodels.Model[DecRWJProjDeveloperProfile],
    developerOnboarded events.Type[DecRWJProjDeveloperOnboarded],
    developerAssignedToProject events.Type[DecRWJProjDeveloperAssignedToProject],
    developerUnassignedFromProject events.Type[DecRWJProjDeveloperUnassignedFromProject],
    projectInitiated events.Type[DecRWJProjProjectInitiated],
    projectCancelled events.Type[DecRWJProjProjectCancelled],
    projectCompleted events.Type[DecRWJProjProjectCompleted],
) (projections.Declaration, error) {
    builder := projections.NewBuilder("remove-with-join-projects", model)
    projections.From(builder, developerOnboarded, func(from *projections.FromBuilder[DecRWJProjDeveloperProfile, DecRWJProjDeveloperOnboarded]) {
        projections.EventSourceID(from, projections.Path[DecRWJProjDeveloperProfile, string]("developerId"))
        projections.Context(from, projections.Path[DecRWJProjDeveloperProfile, time.Time]("onboardedAt"), "occurred")
    })
    projections.Children(builder, projections.Path[DecRWJProjDeveloperProfile, []DecRWJProjProjectAssignment]("currentProjects"), func(child *projections.Builder[DecRWJProjProjectAssignment]) {
        projections.From(child, developerAssignedToProject, func(from *projections.FromBuilder[DecRWJProjProjectAssignment, DecRWJProjDeveloperAssignedToProject]) {
            projections.Context(from, projections.Path[DecRWJProjProjectAssignment, time.Time]("assignedAt"), "occurred")
        },
            projections.UsingParentKey(projections.Path[DecRWJProjDeveloperAssignedToProject, string]("developerId")),
            projections.UsingKey(projections.Path[DecRWJProjDeveloperAssignedToProject, string]("projectId")))
        projections.Join(child, projectInitiated, projections.Path[DecRWJProjProjectAssignment, string]("projectId"), nil)
        child.Configure(
            projections.RemovedWith(developerUnassignedFromProject,
                projections.UsingParentKey(projections.Path[DecRWJProjDeveloperUnassignedFromProject, string]("developerId")),
                projections.UsingKey(projections.Path[DecRWJProjDeveloperUnassignedFromProject, string]("projectId"))),
            projections.RemovedWithJoin(projectCancelled),
            projections.RemovedWithJoin(projectCompleted))
    }, projections.IdentifiedBy(projections.Path[DecRWJProjProjectAssignment, string]("projectId")))
    return builder.Build()
}
```
