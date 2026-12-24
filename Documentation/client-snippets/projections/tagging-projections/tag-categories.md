```go
import (
    "github.com/cratis/chronicle.go/projections"
)

// Projection labels are set with WithLabels. Group them by what they describe.
func projectionLabelCategories() [][]projections.Option {
    return [][]projections.Option{
        {projections.WithLabels("Sales", "Inventory", "Customer")},                // by domain
        {projections.WithLabels("Analytics", "Reporting", "Dashboard", "Search")}, // by purpose
        {projections.WithLabels("Executive", "Operations", "Finance")},            // by stakeholder
        {projections.WithLabels("Immediate", "Eventual")},                         // by consistency model
        {projections.WithLabels("Aggregates", "Lists", "Details")},                // by data type
    }
}
```
