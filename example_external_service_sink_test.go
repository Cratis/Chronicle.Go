// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chronicle_test

import (
	"fmt"
	"net/http"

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
