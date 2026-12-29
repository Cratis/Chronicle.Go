// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package externalservices_test

import (
	"errors"
	"net/http"
	"strings"
	"testing"

	contracts "github.com/cratis/chronicle.go/contracts/externalservices"
	"github.com/cratis/chronicle.go/externalservices"
	"github.com/cratis/chronicle.go/internal/faults"
)

func httpService(t *testing.T, options ...externalservices.Option) *contracts.ExternalServiceWrites {
	t.Helper()
	definition, err := externalservices.Define("Customers", append([]externalservices.Option{externalservices.HTTP("https://customers.example.com")}, options...)...)
	if err != nil {
		t.Fatal(err)
	}
	return definition.KernelDefinition().GetEndpoint().GetWrites()
}

func TestAServiceWithoutWriteConfigurationCarriesNoWritePart(t *testing.T) {
	if writes := httpService(t); writes != nil {
		t.Fatalf("expected no write part, got %v", writes)
	}
}

func TestHTTPOperationsAreCarriedByNameWithRoleMethodRouteHeadersAndBody(t *testing.T) {
	writes := httpService(t,
		externalservices.AllowWrites(),
		externalservices.HTTPUpsert("PutCustomer", http.MethodPut, "/customers/{key}", externalservices.WithOperationHeader("X-Tenant", "a")),
		externalservices.HTTPRemove("DeleteCustomer", "delete", "/customers/{key}", externalservices.WithoutBody()),
		externalservices.HTTPRead("GetCustomer", http.MethodGet, "/customers/{key}", externalservices.WithoutBody()))
	if !writes.GetAllowWrites() || len(writes.GetOperations()) != 3 {
		t.Fatalf("unexpected writes: %v", writes)
	}
	put := writes.GetOperations()["PutCustomer"]
	if put.GetRole() != contracts.ExternalServiceOperationRole_Upsert || put.GetMethod() != "PUT" || put.GetRoute() != "/customers/{key}" ||
		put.GetHeaders()["X-Tenant"] != "a" || put.GetBody() != contracts.ExternalServiceOperationBody_ReadModel || put.GetKeyField() != "" || put.GetBodyField() != "" {
		t.Fatalf("unexpected upsert: %v", put)
	}
	del := writes.GetOperations()["DeleteCustomer"]
	if del.GetRole() != contracts.ExternalServiceOperationRole_Remove || del.GetMethod() != "DELETE" || del.GetBody() != contracts.ExternalServiceOperationBody_Empty {
		t.Fatalf("unexpected remove: %v", del)
	}
	if read := writes.GetOperations()["GetCustomer"]; read.GetRole() != contracts.ExternalServiceOperationRole_Read || read.GetBody() != contracts.ExternalServiceOperationBody_Empty {
		t.Fatalf("unexpected read: %v", read)
	}
}

func TestGRPCOperationsAreCarriedWithMethodKeyFieldAndBodyField(t *testing.T) {
	definition, err := externalservices.Define("Ledger", externalservices.GRPC("https://ledger.example.com"),
		externalservices.AllowWrites(),
		externalservices.GRPCUpsert("PutAccount", "ledger.Accounts/Put", "accountId", externalservices.WithBodyField("account")),
		externalservices.GRPCRemove("DeleteAccount", "ledger.Accounts/Delete", "accountId"),
		externalservices.GRPCRead("GetAccount", "ledger.Accounts/Get", "accountId"))
	if err != nil {
		t.Fatal(err)
	}
	writes := definition.KernelDefinition().GetEndpoint().GetWrites()
	put := writes.GetOperations()["PutAccount"]
	if !writes.GetAllowWrites() || put.GetRole() != contracts.ExternalServiceOperationRole_Upsert || put.GetMethod() != "ledger.Accounts/Put" ||
		put.GetKeyField() != "accountId" || put.GetBodyField() != "account" || put.GetRoute() != "" || len(put.GetHeaders()) != 0 {
		t.Fatalf("unexpected upsert: %v", put)
	}
	if get := writes.GetOperations()["GetAccount"]; get.GetRole() != contracts.ExternalServiceOperationRole_Read || get.GetBodyField() != "" {
		t.Fatalf("unexpected read: %v", get)
	}
	if definition.KernelDefinition().GetEndpoint().GetType() != contracts.ExternalServiceEndpointType_Grpc {
		t.Fatal("expected a gRPC endpoint")
	}
}

func TestAllowWritesAloneIsCarried(t *testing.T) {
	if writes := httpService(t, externalservices.AllowWrites()); !writes.GetAllowWrites() || len(writes.GetOperations()) != 0 {
		t.Fatalf("unexpected writes: %v", writes)
	}
}

func TestOperationHeadersAreCopiedAtDefinition(t *testing.T) {
	definition, err := externalservices.Define("Customers", externalservices.HTTP("https://customers.example.com"),
		externalservices.HTTPUpsert("Put", "PUT", "/c/{key}", externalservices.WithOperationHeader("A", "1")))
	if err != nil {
		t.Fatal(err)
	}
	snapshot := definition.KernelDefinition()
	snapshot.Endpoint.Writes.Operations["Put"].Headers["A"] = "changed"
	if definition.KernelDefinition().Endpoint.Writes.Operations["Put"].Headers["A"] != "1" {
		t.Fatal("a caller change reached the definition")
	}
}

func TestWriteConfigurationThatTheKernelWouldRefuseFailsAtDefinition(t *testing.T) {
	cases := map[string][]externalservices.Option{
		"http method":               {externalservices.HTTP("https://a.example.com"), externalservices.HTTPUpsert("P", "FETCH", "/c/{key}")},
		"route without placeholder": {externalservices.HTTP("https://a.example.com"), externalservices.HTTPUpsert("P", "PUT", "/c")},
		"absolute route":            {externalservices.HTTP("https://a.example.com"), externalservices.HTTPUpsert("P", "PUT", "https://b.example.com/{key}")},
		"protocol relative":         {externalservices.HTTP("https://a.example.com"), externalservices.HTTPUpsert("P", "PUT", "//b.example.com/{key}")},
		"blank operation name":      {externalservices.HTTP("https://a.example.com"), externalservices.HTTPUpsert(" ", "PUT", "/c/{key}")},
		"duplicate name":            {externalservices.HTTP("https://a.example.com"), externalservices.HTTPUpsert("P", "PUT", "/c/{key}"), externalservices.HTTPRead("P", "GET", "/c/{key}")},
		"header injection":          {externalservices.HTTP("https://a.example.com"), externalservices.HTTPUpsert("P", "PUT", "/c/{key}", externalservices.WithOperationHeader("A", "b\r\nC: d"))},
		"nil http option":           {externalservices.HTTP("https://a.example.com"), externalservices.HTTPUpsert("P", "PUT", "/c/{key}", nil)},
		"grpc without slash":        {externalservices.GRPC("https://a.example.com"), externalservices.GRPCUpsert("P", "ledger.Accounts", "id")},
		"grpc two slashes":          {externalservices.GRPC("https://a.example.com"), externalservices.GRPCUpsert("P", "a/b/c", "id")},
		"grpc trailing slash":       {externalservices.GRPC("https://a.example.com"), externalservices.GRPCUpsert("P", "ledger.Accounts/", "id")},
		"grpc without key":          {externalservices.GRPC("https://a.example.com"), externalservices.GRPCUpsert("P", "ledger.Accounts/Put", " ")},
		"http op on grpc":           {externalservices.GRPC("https://a.example.com"), externalservices.HTTPUpsert("P", "PUT", "/c/{key}")},
		"grpc op on http":           {externalservices.HTTP("https://a.example.com"), externalservices.GRPCUpsert("P", "a.B/C", "id")},
		"writes on a database":      {externalservices.PostgreSQL(externalservices.Database{Host: "h", Name: "n"}), externalservices.AllowWrites()},
		"nil grpc option":           {externalservices.GRPC("https://a.example.com"), externalservices.GRPCUpsert("P", "a.B/C", "id", nil)},
		"operation then switch":     {externalservices.HTTP("https://a.example.com"), externalservices.HTTPUpsert("P", "PUT", "/c/{key}"), externalservices.GRPC("https://a.example.com")},
	}
	for name, options := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := externalservices.Define("Svc", options...)
			if !errors.Is(err, faults.ErrInvalidConfiguration) {
				t.Fatalf("expected ErrInvalidConfiguration, got %v", err)
			}
			if err != nil && strings.Contains(err.Error(), "b.example.com") {
				t.Fatalf("the error leaks the route: %v", err)
			}
		})
	}
}
