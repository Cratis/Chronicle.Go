// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package externalservices

import (
	"fmt"
	"maps"
	"net/http"
	"regexp"
	"slices"
	"strings"

	contracts "github.com/cratis/chronicle.go/contracts/externalservices"
)

// keyPlaceholder is where an HTTP route carries the key of the instance. A route can also carry a placeholder for a
// part of a composite key, such as {group}; it needs at least one of either.
const keyPlaceholder = "{key}"

var routePlaceholder = regexp.MustCompile(`\{[A-Za-z_][A-Za-z0-9_.\-]*\}`)

// operationKind records which shape of operation was declared, so Define can refuse the other one.
type operationKind uint8

const (
	httpOperation operationKind = iota + 1
	grpcOperation
)

type declaredOperation struct {
	name      string
	kind      operationKind
	operation *contracts.ExternalServiceOperation
}

// HTTPOperationOption configures an HTTP operation. Nil options are invalid.
type HTTPOperationOption func(*contracts.ExternalServiceOperation)

// GRPCOperationOption configures a gRPC operation. Nil options are invalid.
type GRPCOperationOption func(*contracts.ExternalServiceOperation)

// WithOperationHeader adds or replaces a header sent with an HTTP operation, on top of the service's own headers.
func WithOperationHeader(key, value string) HTTPOperationOption {
	return func(o *contracts.ExternalServiceOperation) {
		if o.Headers == nil {
			o.Headers = map[string]string{}
		}
		o.Headers[key] = value
	}
}

// WithoutBody sends an HTTP operation without a request body, as a DELETE or a GET has none.
// Without it the read model is the JSON body of the request.
func WithoutBody() HTTPOperationOption {
	return func(o *contracts.ExternalServiceOperation) { o.Body = contracts.ExternalServiceOperationBody_Empty }
}

// WithPatchBody sends a JSON Patch (RFC 6902) of what differs between the state the service holds and the desired
// state instead of the read model. Only the top level properties are compared. Use it with a verb such as PATCH.
func WithPatchBody() HTTPOperationOption {
	return func(o *contracts.ExternalServiceOperation) { o.Body = contracts.ExternalServiceOperationBody_Patch }
}

// WithMergePatchBody sends a JSON Merge Patch (RFC 7386) of what differs between the state the service holds and the
// desired state instead of the read model.
func WithMergePatchBody() HTTPOperationOption {
	return func(o *contracts.ExternalServiceOperation) {
		o.Body = contracts.ExternalServiceOperationBody_MergePatch
	}
}

// WithRenamedProperty sends the read model property readModelProperty under the name serviceName in the request body.
func WithRenamedProperty(serviceName, readModelProperty string) HTTPOperationOption {
	return func(o *contracts.ExternalServiceOperation) {
		if o.BodyMap == nil {
			o.BodyMap = map[string]string{}
		}
		o.BodyMap[serviceName] = readModelProperty
	}
}

// WithOmittedProperty leaves a read model property out of the request body, such as one the service owns.
func WithOmittedProperty(readModelProperty string) HTTPOperationOption {
	return func(o *contracts.ExternalServiceOperation) { o.BodyOmit = append(o.BodyOmit, readModelProperty) }
}

// WithBodyValue adds a property with a fixed value to the request body.
func WithBodyValue(serviceName, value string) HTTPOperationOption {
	return func(o *contracts.ExternalServiceOperation) {
		if o.BodyValues == nil {
			o.BodyValues = map[string]string{}
		}
		o.BodyValues[serviceName] = value
	}
}

// WithSecretHeader sends the header with the value of a stored secret (see Secrets), looked up when the request is
// built, so the value is neither in the registration nor in an event. secretName accepts {key}, or a placeholder for a
// part of a composite key, such as "customer-{key}-token". The header must not also have a fixed value
// (WithOperationHeader). Registering a service that names a secret that is not stored is refused.
func WithSecretHeader(header, secretName string) HTTPOperationOption {
	return func(o *contracts.ExternalServiceOperation) {
		if o.HeaderSecrets == nil {
			o.HeaderSecrets = map[string]string{}
		}
		o.HeaderSecrets[header] = secretName
	}
}

// WithSecretValue adds a property to the request body whose value is a stored secret (see Secrets), looked up when
// the request is built. secretName accepts the same placeholders as WithSecretHeader. It is for HTTP operations only.
func WithSecretValue(serviceName, secretName string) HTTPOperationOption {
	return func(o *contracts.ExternalServiceOperation) {
		if o.BodySecrets == nil {
			o.BodySecrets = map[string]string{}
		}
		o.BodySecrets[serviceName] = secretName
	}
}

// WithResponsePath says where in the response the instance is, or the list that holds it, as a dot separated path
// such as "items".
func WithResponsePath(path string) HTTPOperationOption {
	return func(o *contracts.ExternalServiceOperation) { o.ResponsePath = path }
}

// WithResponseMatch picks the instance out of a list in the response: the item whose property equals the value. The
// value is text or a placeholder such as {member} for a part of the key. When no item matches the instance is absent.
func WithResponseMatch(responseProperty, valueOrPlaceholder string) HTTPOperationOption {
	return func(o *contracts.ExternalServiceOperation) {
		if o.ResponseMatch == nil {
			o.ResponseMatch = map[string]string{}
		}
		o.ResponseMatch[responseProperty] = valueOrPlaceholder
	}
}

// Idempotent states that repeating the operation leaves the same result: the service honors the idempotency key
// Chronicle sends, or the write is naturally repeatable. It overrides what the verb implies and is refused on a read.
func Idempotent() HTTPOperationOption {
	return func(o *contracts.ExternalServiceOperation) {
		o.Idempotency = contracts.ExternalServiceOperationIdempotency_Idempotent
	}
}

// NotIdempotent states that repeating the operation can change the result again, such as a PUT that appends. It
// overrides what the verb implies and is refused on a read.
func NotIdempotent() HTTPOperationOption {
	return func(o *contracts.ExternalServiceOperation) {
		o.Idempotency = contracts.ExternalServiceOperationIdempotency_NotIdempotent
	}
}

// Idempotency is what the author of a write operation states about repeating it. It is a statement about the
// operation, not about the Idempotency-Key header: the header is the mechanism Chronicle sends with every write, and
// stating an operation idempotent says the service honors it or that the write is naturally repeatable.
type Idempotency uint8

const (
	// OperationIdempotent means repeating the operation leaves the same result, so a replay can go through it.
	OperationIdempotent Idempotency = iota + 1
	// OperationNotIdempotent means repeating the operation can change the result again, so a replay cannot go through it.
	OperationNotIdempotent
)

func (i Idempotency) contract() (contracts.ExternalServiceOperationIdempotency, bool) {
	switch i {
	case OperationIdempotent:
		return contracts.ExternalServiceOperationIdempotency_Idempotent, true
	case OperationNotIdempotent:
		return contracts.ExternalServiceOperationIdempotency_NotIdempotent, true
	}
	return contracts.ExternalServiceOperationIdempotency_Unspecified, false
}

// WithBodyField puts the read model in this field of the gRPC request message instead of making it the request
// message itself.
func WithBodyField(field string) GRPCOperationOption {
	return func(o *contracts.ExternalServiceOperation) { o.BodyField = field }
}

// AllowWrites gives the kernel permission to write to this service. Without it a read model cannot name the service
// as its sink. Read operations declared on the service are valid without it.
func AllowWrites() Option {
	return func(c *configuration) { c.allowWrites = true }
}

// HTTPUpsert declares the operation that writes a read model to an HTTP service, for example
// HTTPUpsert("PutCustomer", http.MethodPut, "/customers/{key}"). route is relative to the service's address and
// carries {key}, or a placeholder for a part of a composite key such as {group}, where the key of the instance goes, in
// the path or the query string. The read model is the JSON body unless WithoutBody or a patch body is given.
func HTTPUpsert(name, method, route string, options ...HTTPOperationOption) Option {
	return httpOperationOption(name, contracts.ExternalServiceOperationRole_Upsert, method, route, options)
}

// HTTPRemove declares the operation that removes a read model from an HTTP service, for example
// HTTPRemove("DeleteCustomer", http.MethodDelete, "/customers/{key}", externalservices.WithoutBody()).
// Without one a removal fails the partition with an explicit reason.
func HTTPRemove(name, method, route string, options ...HTTPOperationOption) Option {
	return httpOperationOption(name, contracts.ExternalServiceOperationRole_Remove, method, route, options)
}

// HTTPRead declares the operation that reads a read model back from an HTTP service. The kernel needs it to compare
// the computed state with the stored state, and to get the previous state of a reducer. A 404 means there is no state.
func HTTPRead(name, method, route string, options ...HTTPOperationOption) Option {
	return httpOperationOption(name, contracts.ExternalServiceOperationRole_Read, method, route, options)
}

// HTTPPutUpsert declares an upsert sent with PUT, which is idempotent unless NotIdempotent says otherwise.
func HTTPPutUpsert(name, route string, options ...HTTPOperationOption) Option {
	return HTTPUpsert(name, http.MethodPut, route, options...)
}

// HTTPPostUpsert declares an upsert sent with POST, which is not idempotent unless Idempotent says the service
// honors the idempotency key.
func HTTPPostUpsert(name, route string, options ...HTTPOperationOption) Option {
	return HTTPUpsert(name, http.MethodPost, route, options...)
}

// HTTPPatchUpsert declares an upsert sent with PATCH, which is not idempotent unless Idempotent says so.
func HTTPPatchUpsert(name, route string, options ...HTTPOperationOption) Option {
	return HTTPUpsert(name, http.MethodPatch, route, options...)
}

// HTTPDeleteRemove declares a remove sent with DELETE, which is idempotent unless NotIdempotent says otherwise.
func HTTPDeleteRemove(name, route string, options ...HTTPOperationOption) Option {
	return HTTPRemove(name, http.MethodDelete, route, options...)
}

// HTTPPostRemove declares a remove sent with POST, which is not idempotent unless Idempotent says so.
func HTTPPostRemove(name, route string, options ...HTTPOperationOption) Option {
	return HTTPRemove(name, http.MethodPost, route, options...)
}

// HTTPGetRead declares a read sent with GET. A read is always safe to repeat and states no idempotency.
func HTTPGetRead(name, route string, options ...HTTPOperationOption) Option {
	return HTTPRead(name, http.MethodGet, route, append([]HTTPOperationOption{WithoutBody()}, options...)...)
}

// HTTPPostRead declares a read sent with POST, for a service that takes the key in the body. A read is always safe
// to repeat and states no idempotency.
func HTTPPostRead(name, route string, options ...HTTPOperationOption) Option {
	return HTTPRead(name, http.MethodPost, route, options...)
}

func httpOperationOption(name string, role contracts.ExternalServiceOperationRole, method, route string, options []HTTPOperationOption) Option {
	operation := &contracts.ExternalServiceOperation{Role: role, Method: strings.ToUpper(strings.TrimSpace(method)), Route: route}
	failed := false
	for _, option := range options {
		if option == nil {
			failed = true
			continue
		}
		option(operation)
	}
	return func(c *configuration) {
		if failed {
			c.writeErrs = append(c.writeErrs, "nil operation option on "+name)
		}
		c.operations = append(c.operations, declaredOperation{name, httpOperation, operation})
	}
}

// GRPCUpsert declares the unary method that writes a read model to a gRPC service. method is
// package.Service/Method, keyField is the field of the request message that carries the key of the instance. The read
// model is the request message, or the field WithBodyField names.
//
// Deprecated: the operation is treated as not idempotent, so a sink that uses it cannot be replayed. Use
// GRPCUpsertWithIdempotency to state whether repeating the call leaves the same result.
func GRPCUpsert(name, method, keyField string, options ...GRPCOperationOption) Option {
	return grpcOperationOption(name, contracts.ExternalServiceOperationRole_Upsert, method, keyField, options)
}

// GRPCUpsertWithIdempotency declares the unary method that writes a read model to a gRPC service and states whether
// repeating it leaves the same result. A method has no verb to say it, so there is no default: a replay can only go
// through idempotent writes. Prefer it over GRPCUpsert.
func GRPCUpsertWithIdempotency(name, method, keyField string, idempotency Idempotency, options ...GRPCOperationOption) Option {
	return grpcOperationOption(name, contracts.ExternalServiceOperationRole_Upsert, method, keyField, append(options, withIdempotency(idempotency)))
}

// GRPCRemoveWithIdempotency declares the unary method that removes a read model from a gRPC service and states
// whether repeating it leaves the same result. Prefer it over GRPCRemove.
func GRPCRemoveWithIdempotency(name, method, keyField string, idempotency Idempotency, options ...GRPCOperationOption) Option {
	return grpcOperationOption(name, contracts.ExternalServiceOperationRole_Remove, method, keyField, append(options, withIdempotency(idempotency)))
}

func withIdempotency(idempotency Idempotency) GRPCOperationOption {
	return func(o *contracts.ExternalServiceOperation) {
		value, stated := idempotency.contract()
		if !stated {
			// Left unspecified so validation can name the operation.
			o.Idempotency = contracts.ExternalServiceOperationIdempotency(-1)
			return
		}
		o.Idempotency = value
	}
}

// GRPCRemove declares the unary method that removes a read model from a gRPC service. Without one a removal fails the
// partition with an explicit reason.
//
// Deprecated: the operation is treated as not idempotent, so a sink that uses it cannot be replayed. Use
// GRPCRemoveWithIdempotency to state whether repeating the call leaves the same result.
func GRPCRemove(name, method, keyField string, options ...GRPCOperationOption) Option {
	return grpcOperationOption(name, contracts.ExternalServiceOperationRole_Remove, method, keyField, options)
}

// GRPCRead declares the unary method that reads a read model back from a gRPC service. The kernel needs it to compare
// the computed state with the stored state, and to get the previous state of a reducer. NotFound means there is no state.
func GRPCRead(name, method, keyField string, options ...GRPCOperationOption) Option {
	return grpcOperationOption(name, contracts.ExternalServiceOperationRole_Read, method, keyField, options)
}

func grpcOperationOption(name string, role contracts.ExternalServiceOperationRole, method, keyField string, options []GRPCOperationOption) Option {
	operation := &contracts.ExternalServiceOperation{Role: role, Method: strings.TrimSpace(method), KeyField: keyField}
	failed := false
	for _, option := range options {
		if option == nil {
			failed = true
			continue
		}
		option(operation)
	}
	return func(c *configuration) {
		if failed {
			c.writeErrs = append(c.writeErrs, "nil operation option on "+name)
		}
		c.operations = append(c.operations, declaredOperation{name, grpcOperation, operation})
	}
}

var httpMethods = []string{http.MethodGet, http.MethodPut, http.MethodPost, http.MethodPatch, http.MethodDelete}

// writes builds the write part for the final endpoint kind, or nil when none was declared.
// Every rule mirrors what the kernel refuses at registration, so a mistake fails here and not there.
func (c *configuration) writes() (*contracts.ExternalServiceWrites, error) {
	if !c.allowWrites && len(c.operations) == 0 && len(c.writeErrs) == 0 {
		return nil, nil
	}
	if len(c.writeErrs) > 0 {
		return nil, invalid(c.writeErrs[0])
	}
	kind := httpOperation
	switch c.endpoint.Type {
	case contracts.ExternalServiceEndpointType_Http:
	case endpointTypeGrpc:
		kind = grpcOperation
	default:
		return nil, invalid("only an HTTP or gRPC external service can be written to")
	}
	writes := &contracts.ExternalServiceWrites{AllowWrites: c.allowWrites, Operations: map[string]*contracts.ExternalServiceOperation{}}
	for _, declared := range c.operations {
		if err := declared.validate(kind); err != nil {
			return nil, err
		}
		if _, duplicate := writes.Operations[declared.name]; duplicate {
			return nil, invalid(fmt.Sprintf("operation %q is declared twice", declared.name))
		}
		writes.Operations[declared.name] = declared.operation
	}
	return writes, nil
}

func (d declaredOperation) validate(endpoint operationKind) error {
	if strings.TrimSpace(d.name) == "" {
		return invalid("an operation needs a name")
	}
	if d.kind != endpoint {
		if endpoint == httpOperation {
			return invalid(fmt.Sprintf("operation %q is a gRPC operation on an HTTP service", d.name))
		}
		return invalid(fmt.Sprintf("operation %q is an HTTP operation on a gRPC service", d.name))
	}
	o := d.operation
	if o.Idempotency < 0 || o.Idempotency > contracts.ExternalServiceOperationIdempotency_NotIdempotent {
		return invalid(fmt.Sprintf("operation %q needs Idempotent or NotIdempotent as its idempotency", d.name))
	}
	if o.Role == contracts.ExternalServiceOperationRole_Read && o.Idempotency != contracts.ExternalServiceOperationIdempotency_Unspecified {
		return invalid(fmt.Sprintf("operation %q is a read, which is always safe to repeat and states no idempotency", d.name))
	}
	if d.kind == grpcOperation {
		slash := strings.Index(o.Method, "/")
		if slash <= 0 || slash == len(o.Method)-1 || strings.Contains(o.Method[slash+1:], "/") {
			return invalid(fmt.Sprintf("the method of operation %q must be package.Service/Method", d.name))
		}
		if strings.TrimSpace(o.KeyField) == "" {
			return invalid(fmt.Sprintf("operation %q needs the request field the key of the instance goes in", d.name))
		}
		return nil
	}
	if !slices.Contains(httpMethods, o.Method) {
		return invalid(fmt.Sprintf("the method of operation %q must be GET, PUT, POST, PATCH or DELETE", d.name))
	}
	if !routePlaceholder.MatchString(o.Route) {
		return invalid(fmt.Sprintf("the route of operation %q must contain %s, or a placeholder such as {group} for a part of the key, where the instance goes", d.name, keyPlaceholder))
	}
	if strings.Contains(o.Route, "://") || strings.HasPrefix(o.Route, "//") {
		return invalid(fmt.Sprintf("the route of operation %q must be relative to the address of the service", d.name))
	}
	for key, value := range o.Headers {
		if strings.TrimSpace(key) == "" || strings.ContainsAny(key+value, "\r\n") {
			return invalid(fmt.Sprintf("operation %q has an invalid header", d.name))
		}
	}
	o.Headers = maps.Clone(o.Headers)
	return nil
}
