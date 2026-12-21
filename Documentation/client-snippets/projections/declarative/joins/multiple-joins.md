```go
import (
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type DecJoinsMultiEmployeeAssigned struct {
    GroupID      string `json:"groupID"`
    DepartmentID string `json:"departmentID"`
    LocationID   string `json:"locationID"`
}

type DecJoinsMultiGroupCreated struct {
    Name string `json:"name"`
}

type DecJoinsMultiDepartmentCreated struct {
    Name string `json:"name"`
}

type DecJoinsMultiLocationUpdated struct {
    Address string `json:"address"`
}

type DecJoinsMultiEmployeeSummary struct {
    ID              string  `json:"id" chronicle:"key"`
    GroupID         *string `json:"groupID"`
    GroupName       *string `json:"groupName"`
    DepartmentID    *string `json:"departmentID"`
    DepartmentName  *string `json:"departmentName"`
    LocationID      *string `json:"locationID"`
    LocationAddress *string `json:"locationAddress"`
}

func decJoinsMultiEmployeeSummary(
    model readmodels.Model[DecJoinsMultiEmployeeSummary],
    employeeAssigned events.Type[DecJoinsMultiEmployeeAssigned],
    groupCreated events.Type[DecJoinsMultiGroupCreated],
    departmentCreated events.Type[DecJoinsMultiDepartmentCreated],
    locationUpdated events.Type[DecJoinsMultiLocationUpdated],
) (projections.Declaration, error) {
    builder := projections.NewBuilder("joins-multiple-joins", model)
    projections.From(builder, employeeAssigned, nil)
    projections.Join(builder, groupCreated, projections.Path[DecJoinsMultiEmployeeSummary, *string]("groupId"), func(from *projections.FromBuilder[DecJoinsMultiEmployeeSummary, DecJoinsMultiGroupCreated]) {
        projections.MapAs(from, projections.Path[DecJoinsMultiEmployeeSummary, *string]("groupName"), projections.Path[DecJoinsMultiGroupCreated, string]("name"))
    })
    projections.Join(builder, departmentCreated, projections.Path[DecJoinsMultiEmployeeSummary, *string]("departmentId"), func(from *projections.FromBuilder[DecJoinsMultiEmployeeSummary, DecJoinsMultiDepartmentCreated]) {
        projections.MapAs(from, projections.Path[DecJoinsMultiEmployeeSummary, *string]("departmentName"), projections.Path[DecJoinsMultiDepartmentCreated, string]("name"))
    })
    projections.Join(builder, locationUpdated, projections.Path[DecJoinsMultiEmployeeSummary, *string]("locationId"), func(from *projections.FromBuilder[DecJoinsMultiEmployeeSummary, DecJoinsMultiLocationUpdated]) {
        projections.MapAs(from, projections.Path[DecJoinsMultiEmployeeSummary, *string]("locationAddress"), projections.Path[DecJoinsMultiLocationUpdated, string]("address"))
    })
    return builder.Build()
}
```
