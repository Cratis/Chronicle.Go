```go
import (
    "github.com/cratis/chronicle.go/reducers"
)

// A reducer takes its labels from one WithTags option. Group them by what they describe.
func reducerTagCategories() [][]reducers.Option {
    return [][]reducers.Option{
        {reducers.WithTags("Sales", "Inventory", "Customer")},             // by domain
        {reducers.WithTags("Analytics", "Reporting", "Dashboard", "Auditing")}, // by purpose
        {reducers.WithTags("Executive", "Operations", "Finance")},         // by stakeholder
        {reducers.WithTags("Aggregates", "Summaries", "Metrics")},         // by data type
    }
}
```
