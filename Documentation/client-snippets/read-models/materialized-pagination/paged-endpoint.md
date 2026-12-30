```go
import (
    "encoding/json"
    "net/http"
    "strconv"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/readmodels"
    "encoding/json"
)

type MpeOrder struct {
    ID           string  `json:"id" chronicle:"key"`
    CustomerName string  `json:"customerName"`
    Total        float64 `json:"total"`
}

func ordersHandler(store *chronicle.EventStore, model readmodels.Model[MpeOrder]) http.HandlerFunc {
    return func(w http.ResponseWriter, r *http.Request) {
        page, _ := strconv.Atoi(r.URL.Query().Get("page"))
        pageSize, err := strconv.Atoi(r.URL.Query().Get("pageSize"))
        if err != nil || pageSize <= 0 {
            pageSize = 20
        }
        orders, err := readmodels.For(store.ReadModels(), model).Materialized().GetInstances(r.Context(),
            &readmodels.Window{Skip: int32(page * pageSize), Take: int32(pageSize)})
        if err != nil {
            http.Error(w, err.Error(), http.StatusInternalServerError)
            return
        }
        _ = json.NewEncoder(w).Encode(orders)
    }
}
```
