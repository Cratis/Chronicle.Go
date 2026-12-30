// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chronicle_test

import (
	"context"
	"fmt"
	"testing"

	chronicle "github.com/cratis/chronicle.go"
	"github.com/cratis/chronicle.go/externalservices"
	"github.com/cratis/chronicle.go/readmodels"
	"github.com/cratis/chronicle.go/secrets"
)

type customerRecord struct{ ID, Name string }

func ExampleWithExternalServiceSink() {
	// The service is the storage: declare it, with the operations that write and read it.
	service, err := externalservices.Define("CustomersApi",
		externalservices.HTTP("https://customers.example.com"),
		externalservices.AllowWrites(),
		externalservices.HTTPPutUpsert("PutCustomer", "/customers/{key}"),
		externalservices.HTTPDeleteRemove("DeleteCustomer", "/customers/{key}", externalservices.WithoutBody()),
		externalservices.HTTPGetRead("GetCustomer", "/customers/{key}"))
	if err != nil {
		panic(err)
	}

	// The read model names the service and the operations it uses.
	registry := chronicle.NewRegistry()
	model, err := chronicle.RegisterReadModel[customerRecord](registry,
		readmodels.WithExternalServiceSink("CustomersApi", "PutCustomer", "GetCustomer",
			readmodels.WithRemoveOperation("DeleteCustomer"), readmodels.DisallowReplay()))
	if err != nil {
		panic(err)
	}

	sink, _ := model.Descriptor().ExternalServiceSink()
	fmt.Println(service.Name(), model.Descriptor().Sink().Type, sink.Upsert, sink.Remove, sink.Read, model.Descriptor().Replayable())
	// Output: CustomersApi ExternalService PutCustomer DeleteCustomer GetCustomer false
}

// external-services-register-http:start
func registerCustomersApi(ctx context.Context, store *chronicle.EventStore, token string) error {
	return store.ExternalServices().Register(ctx, "CustomersApi",
		externalservices.HTTP("https://customers.example.com"),
		externalservices.WithBearerToken(token),
		externalservices.AllowWrites(),
		externalservices.HTTPPutUpsert("PutCustomer", "/customers/{key}"),
		externalservices.HTTPDeleteRemove("DeleteCustomer", "/customers/{key}", externalservices.WithoutBody()),
		externalservices.HTTPGetRead("GetCustomer", "/customers/{key}"))
}

// external-services-register-http:end

// external-services-register-http-idempotency:start
func registerOrdersApi(ctx context.Context, store *chronicle.EventStore) error {
	return store.ExternalServices().Register(ctx, "OrdersApi",
		externalservices.HTTP("https://orders.example.com"),
		externalservices.AllowWrites(),

		// A POST is not idempotent by its verb; the service honors the Idempotency-Key header, so say so.
		externalservices.HTTPPostUpsert("CreateOrder", "/orders/{key}", externalservices.Idempotent()),

		// A DELETE is idempotent by its verb; this service appends to an audit trail, so it is not.
		externalservices.HTTPDeleteRemove("CancelOrder", "/orders/{key}", externalservices.NotIdempotent()),
		externalservices.HTTPGetRead("GetOrder", "/orders/{key}"))
}

// external-services-register-http-idempotency:end

// external-services-register-http-secrets:start
func registerOrdersApiWithSecrets(ctx context.Context, store *chronicle.EventStore, apiKey, clientSecret, customerID, customerToken string) error {
	// Store the secrets first: registering a service that names a secret that is not stored is refused.
	if err := store.Secrets().Set(ctx, "orders-api-key", apiKey, secrets.ScopeEventStore); err != nil {
		return err
	}
	if err := store.Secrets().Set(ctx, "orders-client-secret", clientSecret, secrets.ScopeEventStore); err != nil {
		return err
	}
	if err := store.Secrets().Set(ctx, "customer-"+customerID+"-token", customerToken, secrets.ScopeEventStore); err != nil {
		return err
	}
	return store.ExternalServices().Register(ctx, "OrdersApi",
		externalservices.HTTP("https://orders.example.com"),
		externalservices.AllowWrites(),
		externalservices.HTTPPutUpsert("PutOrder", "/orders/{key}",
			// The header value comes from the stored secret when the request is built.
			externalservices.WithSecretHeader("X-Api-Key", "orders-api-key"),
			// {key} is the key of the instance, so every order is written with its own customer's token.
			externalservices.WithSecretHeader("X-Customer-Token", "customer-{key}-token"),
			// A body property takes its value from a secret the same way.
			externalservices.WithSecretValue("client_secret", "orders-client-secret")),
		externalservices.HTTPDeleteRemove("DeleteOrder", "/orders/{key}",
			externalservices.WithoutBody(),
			externalservices.WithSecretHeader("X-Api-Key", "orders-api-key")))
}

// external-services-register-http-secrets:end

// external-services-managed-identity:start
func registerManagedIdentityServices(ctx context.Context, store *chronicle.EventStore) error {
	// The Kernel acquires the token with its own identity, for the scope the operator approved.
	if err := store.ExternalServices().Register(ctx, "OrdersApi",
		externalservices.HTTP("https://orders.example.com"),
		externalservices.WithManagedIdentity("api://<orders-application-id>/.default")); err != nil {
		return err
	}

	// A user-assigned identity names its client id.
	return store.ExternalServices().Register(ctx, "BillingApi",
		externalservices.HTTP("https://billing.example.com"),
		externalservices.WithUserAssignedManagedIdentity("api://<billing-application-id>/.default", "<managed-identity-client-id>"))
}

// external-services-managed-identity:end

// secrets-set-and-remove:start
func manageSecrets(ctx context.Context, store *chronicle.EventStore, apiKey, tenantAPIKey, token string) error {
	// A secret of the event store: every namespace of it sees the secret.
	if err := store.Secrets().Set(ctx, "orders-api-key", apiKey, secrets.ScopeEventStore); err != nil {
		return err
	}

	// A secret of one namespace, the namespace of the event store the client uses, takes precedence over one of the event store.
	if err := store.Secrets().Set(ctx, "orders-api-key", tenantAPIKey, secrets.ScopeNamespace); err != nil {
		return err
	}

	// A global secret is visible to every event store, so only an administrator can set it.
	if err := store.Secrets().Set(ctx, "shared-webhook-token", token, secrets.ScopeGlobal); err != nil {
		return err
	}

	// Only names and scopes come back; there is no way to read a value.
	listed, err := store.Secrets().List(ctx)
	if err != nil {
		return err
	}
	for _, secret := range listed {
		fmt.Printf("%s (%s)\n", secret.Name, secret.Scope)
	}

	removed, err := store.Secrets().Remove(ctx, "orders-api-key", secrets.ScopeNamespace)
	_ = removed
	return err
}

// secrets-set-and-remove:end

// external-services-register-grpc:start
func registerLedger(ctx context.Context, store *chronicle.EventStore) error {
	return store.ExternalServices().Register(ctx, "Ledger",
		externalservices.GRPC("https://ledger.example.com"),
		externalservices.AllowWrites(),
		externalservices.GRPCUpsertWithIdempotency("PutAccount", "ledger.Accounts/Put", "accountId", externalservices.OperationIdempotent, externalservices.WithBodyField("account")),
		externalservices.GRPCRemoveWithIdempotency("DeleteAccount", "ledger.Accounts/Delete", "accountId", externalservices.OperationIdempotent),
		externalservices.GRPCRead("GetAccount", "ledger.Accounts/Get", "accountId"))
}

// external-services-register-grpc:end

// Example_registerExternalServices compiles the registration snippets against a
// live store. It has no Output comment, so it is built and vetted but not run.
func Example_registerExternalServices() {
	var store *chronicle.EventStore // connected with chronicle.Connect in an application
	ctx := context.Background()
	fmt.Println(registerCustomersApi(ctx, store, "token"), registerLedger(ctx, store), registerOrdersApi(ctx, store))
	fmt.Println(registerOrdersApiWithSecrets(ctx, store, "key", "secret", "customer", "token"), registerManagedIdentityServices(ctx, store), manageSecrets(ctx, store, "key", "tenant-key", "token"))
}

// external-service-declare-sink:start
func declareCustomerSink(registry *chronicle.Registry) error {
	_, err := chronicle.RegisterReadModel[customerRecord](registry,
		readmodels.WithExternalServiceSink("CustomersApi", "PutCustomer", "GetCustomer",
			readmodels.WithRemoveOperation("DeleteCustomer")))
	return err
}

// external-service-declare-sink:end

// external-service-allow-replay:start
func declareReplayableCustomerSink(registry *chronicle.Registry) error {
	_, err := chronicle.RegisterReadModel[customerRecord](registry,
		readmodels.WithExternalServiceSink("CustomersApi", "PutCustomer", "GetCustomer",
			readmodels.WithRemoveOperation("DeleteCustomer"),
			readmodels.AllowReplay()))
	return err
}

// external-service-allow-replay:end

// external-service-disallow-replay:start
func declareNonReplayableCustomerSink(registry *chronicle.Registry) error {
	_, err := chronicle.RegisterReadModel[customerRecord](registry,
		readmodels.WithExternalServiceSink("CustomersApi", "PutCustomer", "GetCustomer",
			readmodels.WithRemoveOperation("DeleteCustomer"),
			readmodels.DisallowReplay()))
	return err
}

// external-service-disallow-replay:end

func TestExternalServiceSnippetsMatchCompiledExamples(t *testing.T) {
	for snippet, marker := range map[string]string{
		"external-services/write-operations/register-http":             "external-services-register-http",
		"external-services/write-operations/register-grpc":             "external-services-register-grpc",
		"sinks/external-service/declare-sink":                          "external-service-declare-sink",
		"sinks/external-service/disallow-replay":                       "external-service-disallow-replay",
		"sinks/external-service/allow-replay":                          "external-service-allow-replay",
		"external-services/write-operations/register-http-idempotency": "external-services-register-http-idempotency",
		"external-services/write-operations/register-http-secrets":     "external-services-register-http-secrets",
		"external-services/managed-identity":                           "external-services-managed-identity",
		"secrets/set-and-remove":                                       "secrets-set-and-remove",
	} {
		checkProjectionSnippets(t, "example_external_service_sink_test.go", "Documentation/client-snippets/"+snippet+".md", []string{marker})
	}
	registry := chronicle.NewRegistry()
	if err := declareNonReplayableCustomerSink(registry); err != nil {
		t.Fatal(err)
	}
	if err := declareReplayableCustomerSink(chronicle.NewRegistry()); err != nil {
		t.Fatal(err)
	}
	if err := declareCustomerSink(chronicle.NewRegistry()); err != nil {
		t.Fatal(err)
	}
}
