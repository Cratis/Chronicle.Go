```go
import (
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type AutoMapJoinEmployeeHired struct {
    EmployeeName string `json:"employeeName"`
    DepartmentID string `json:"departmentId"`
}

type AutoMapJoinDepartmentRenamed struct {
    DepartmentName string `json:"departmentName"`
}

type AutoMapJoinEmployee struct {
    ID             string `json:"id" chronicle:"key"`
    EmployeeName   string `json:"employeeName"`
    DepartmentID   string `json:"departmentId"`
    DepartmentName string `json:"departmentName"`
}

func autoMapJoinEmployee(
    model readmodels.Model[AutoMapJoinEmployee],
    employeeHired events.Type[AutoMapJoinEmployeeHired],
    departmentRenamed events.Type[AutoMapJoinDepartmentRenamed],
) (projections.Declaration, error) {
    builder := projections.NewBuilder("auto-map-join", model)
    projections.From(builder, employeeHired, nil)
    // DepartmentName is mapped by name from the joined event.
    projections.Join(builder, departmentRenamed, projections.Path[AutoMapJoinEmployee, string]("departmentId"), nil)
    return builder.Build()
}
```
