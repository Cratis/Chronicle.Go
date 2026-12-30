```go
import (
    "reflect"
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/reactors"
)

type SeMSpecialResult struct{}

type SeMHandler struct{}

func (SeMHandler) CanHandleReturnType(typ reflect.Type) bool { return typ == reflect.TypeFor[SeMSpecialResult]() }

func (SeMHandler) CanHandle(_ reactors.SideEffectContext, value any) bool {
    _, ok := value.(SeMSpecialResult)
    return ok
}

func (SeMHandler) Handle(_ context.Context, _ reactors.SideEffectContext, _ any) error {
    // Do whatever this result means: write to an outbox, call a service, and so on.
    return nil
}

func registerSeMHandler(registry *chronicle.Registry) error {
    return chronicle.RegisterReactorSideEffectHandler(registry, SeMHandler{})
}
```
