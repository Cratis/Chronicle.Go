```go
import (
    "github.com/cratis/chronicle.go/reactors"
)

// A reactor takes its labels from one WithTags option. Group them by what they describe.
func tagCategoryOptions() [][]reactors.Option {
    return [][]reactors.Option{
        {reactors.WithTags("Notifications", "ExternalAPI", "MessageQueue", "FileSystem")}, // by integration type
        {reactors.WithTags("Sales", "Inventory", "Customer", "Shipping")},                 // by domain
        {reactors.WithTags("Email", "SMS", "Push", "Webhook")},                            // by communication channel
        {reactors.WithTags("Integration", "Alerting", "Monitoring", "Automation")},        // by purpose
        {reactors.WithTags("Customer", "Operations", "Finance", "Support")},               // by stakeholder
    }
}
```
