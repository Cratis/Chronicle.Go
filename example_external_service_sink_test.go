// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chronicle_test

import (
	"context"
	"fmt"
	"net/http"
	"testing"

	chronicle "github.com/cratis/chronicle.go"
	"github.com/cratis/chronicle.go/externalservices"
	"github.com/cratis/chronicle.go/readmodels"
)

type customerRecord struct{ ID, Name string }

func ExampleWithExternalServiceSink() {
	// The service is the storage: declare it, with the operations that write and read it.
	service, err := externalservices.Define("CustomersApi",
		externalservices.HTTP("https://customers.example.com"),
		externalservices.AllowWrites(),
		externalservices.HTTPUpsert("PutCustomer", http.MethodPut, "/customers/{key}"),
		externalservices.HTTPRemove("DeleteCustomer", http.MethodDelete, "/customers/{key}", externalservices.WithoutBody()),
		externalservices.HTTPRead("GetCustomer", http.MethodGet, "/customers/{key}", externalservices.WithoutBody()))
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
		externalservices.HTTPUpsert("PutCustomer", http.MethodPut, "/customers/{key}"),
		externalservices.HTTPRemove("DeleteCustomer", http.MethodDelete, "/customers/{key}", externalservices.WithoutBody()),
		externalservices.HTTPRead("GetCustomer", http.MethodGet, "/customers/{key}", externalservices.WithoutBody()))
}

// external-services-register-http:end

// external-services-register-grpc:start
func registerLedger(ctx context.Context, store *chronicle.EventStore) error {
	return store.ExternalServices().Register(ctx, "Ledger",
		externalservices.GRPC("https://ledger.example.com"),
		externalservices.AllowWrites(),
		externalservices.GRPCUpsert("PutAccount", "ledger.Accounts/Put", "accountId", externalservices.WithBodyField("account")),
		externalservices.GRPCRemove("DeleteAccount", "ledger.Accounts/Delete", "accountId"),
		externalservices.GRPCRead("GetAccount", "ledger.Accounts/Get", "accountId"))
}

// external-services-register-grpc:end

// Example_registerExternalServices compiles the registration snippets against a
// live store. It has no Output comment, so it is built and vetted but not run.
func Example_registerExternalServices() {
	var store *chronicle.EventStore // connected with chronicle.Connect in an application
	ctx := context.Background()
	fmt.Println(registerCustomersApi(ctx, store, "token"), registerLedger(ctx, store))
}

// external-service-declare-sink:start
func declareCustomerSink(registry *chronicle.Registry) error {
	_, err := chronicle.RegisterReadModel[customerRecord](registry,
		readmodels.WithExternalServiceSink("CustomersApi", "PutCustomer", "GetCustomer",
			readmodels.WithRemoveOperation("DeleteCustomer")))
	return err
}

// external-service-declare-sink:end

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
		"external-services/write-operations/register-http": "external-services-register-http",
		"external-services/write-operations/register-grpc": "external-services-register-grpc",
		"sinks/external-service/declare-sink":              "external-service-declare-sink",
		"sinks/external-service/disallow-replay":           "external-service-disallow-replay",
	} {
		checkProjectionSnippets(t, "example_external_service_sink_test.go", "Documentation/client-snippets/"+snippet+".md", []string{marker})
	}
	registry := chronicle.NewRegistry()
	if err := declareNonReplayableCustomerSink(registry); err != nil {
		t.Fatal(err)
	}
	if err := declareCustomerSink(chronicle.NewRegistry()); err != nil {
		t.Fatal(err)
	}
}
