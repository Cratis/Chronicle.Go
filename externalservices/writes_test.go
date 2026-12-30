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
		externalservices.GRPCUpsertWithIdempotency("PutAccount", "ledger.Accounts/Put", "accountId", externalservices.OperationIdempotent, externalservices.WithBodyField("account")),
		externalservices.GRPCRemoveWithIdempotency("DeleteAccount", "ledger.Accounts/Delete", "accountId", externalservices.OperationNotIdempotent),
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
		"idempotency out of range":  {externalservices.GRPC("https://a.example.com"), externalservices.GRPCUpsertWithIdempotency("P", "a.B/C", "id", externalservices.Idempotency(0))},
		"idempotency on a read":     {externalservices.HTTP("https://a.example.com"), externalservices.HTTPGetRead("R", "/c/{key}", externalservices.Idempotent())},
		"nil http option":           {externalservices.HTTP("https://a.example.com"), externalservices.HTTPUpsert("P", "PUT", "/c/{key}", nil)},
		"grpc without slash":        {externalservices.GRPC("https://a.example.com"), externalservices.GRPCUpsertWithIdempotency("P", "ledger.Accounts", "id", externalservices.OperationIdempotent)},
		"grpc two slashes":          {externalservices.GRPC("https://a.example.com"), externalservices.GRPCUpsertWithIdempotency("P", "a/b/c", "id", externalservices.OperationIdempotent)},
		"grpc trailing slash":       {externalservices.GRPC("https://a.example.com"), externalservices.GRPCUpsertWithIdempotency("P", "ledger.Accounts/", "id", externalservices.OperationIdempotent)},
		"grpc without key":          {externalservices.GRPC("https://a.example.com"), externalservices.GRPCUpsertWithIdempotency("P", "ledger.Accounts/Put", " ", externalservices.OperationIdempotent)},
		"http op on grpc":           {externalservices.GRPC("https://a.example.com"), externalservices.HTTPUpsert("P", "PUT", "/c/{key}")},
		"grpc op on http":           {externalservices.HTTP("https://a.example.com"), externalservices.GRPCUpsertWithIdempotency("P", "a.B/C", "id", externalservices.OperationIdempotent)},
		"writes on a database":      {externalservices.PostgreSQL(externalservices.Database{Host: "h", Name: "n"}), externalservices.AllowWrites()},
		"nil grpc option":           {externalservices.GRPC("https://a.example.com"), externalservices.GRPCUpsertWithIdempotency("P", "a.B/C", "id", externalservices.OperationIdempotent, nil)},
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

func operationsOf(t *testing.T, options ...externalservices.Option) map[string]*contracts.ExternalServiceOperation {
	t.Helper()
	return httpService(t, append([]externalservices.Option{externalservices.AllowWrites()}, options...)...).GetOperations()
}

func TestTypedHTTPBuildersCarryTheVerbAndLeaveTheIdempotencyToIt(t *testing.T) {
	operations := operationsOf(t,
		externalservices.HTTPPutUpsert("Put", "/c/{key}"),
		externalservices.HTTPPostUpsert("Post", "/c/{key}"),
		externalservices.HTTPPatchUpsert("Patch", "/c/{key}"),
		externalservices.HTTPDeleteRemove("Delete", "/c/{key}", externalservices.WithoutBody()),
		externalservices.HTTPPostRemove("PostRemove", "/c/{key}/remove"),
		externalservices.HTTPGetRead("Get", "/c/{key}"),
		externalservices.HTTPPostRead("PostRead", "/c/read/{key}"))
	want := map[string]struct {
		role   contracts.ExternalServiceOperationRole
		method string
	}{
		"Put": {contracts.ExternalServiceOperationRole_Upsert, "PUT"}, "Post": {contracts.ExternalServiceOperationRole_Upsert, "POST"},
		"Patch": {contracts.ExternalServiceOperationRole_Upsert, "PATCH"}, "Delete": {contracts.ExternalServiceOperationRole_Remove, "DELETE"},
		"PostRemove": {contracts.ExternalServiceOperationRole_Remove, "POST"}, "Get": {contracts.ExternalServiceOperationRole_Read, "GET"},
		"PostRead": {contracts.ExternalServiceOperationRole_Read, "POST"},
	}
	for name, expected := range want {
		operation := operations[name]
		if operation.GetRole() != expected.role || operation.GetMethod() != expected.method || operation.GetIdempotency() != contracts.ExternalServiceOperationIdempotency_Unspecified {
			t.Errorf("%s: %v", name, operation)
		}
	}
	if operations["Get"].GetBody() != contracts.ExternalServiceOperationBody_Empty {
		t.Error("a GET read has no body")
	}
}

func TestHTTPOperationsStateIdempotencyOverTheVerb(t *testing.T) {
	operations := operationsOf(t,
		externalservices.HTTPPostUpsert("Post", "/c/{key}", externalservices.Idempotent()),
		externalservices.HTTPPutUpsert("Put", "/c/{key}", externalservices.NotIdempotent()),
		externalservices.HTTPUpsert("Generic", http.MethodPatch, "/g/{key}", externalservices.Idempotent(), externalservices.WithPatchBody()),
		externalservices.HTTPDeleteRemove("Delete", "/c/{key}", externalservices.NotIdempotent(), externalservices.Idempotent()))
	for name, want := range map[string]contracts.ExternalServiceOperationIdempotency{
		"Post": contracts.ExternalServiceOperationIdempotency_Idempotent, "Put": contracts.ExternalServiceOperationIdempotency_NotIdempotent,
		"Generic": contracts.ExternalServiceOperationIdempotency_Idempotent, "Delete": contracts.ExternalServiceOperationIdempotency_Idempotent,
	} {
		if got := operations[name].GetIdempotency(); got != want {
			t.Errorf("%s: %v, want %v", name, got, want)
		}
	}
}

func TestGRPCWritesCarryTheStatedIdempotency(t *testing.T) {
	definition, err := externalservices.Define("Ledger", externalservices.GRPC("https://ledger.example.com"), externalservices.AllowWrites(),
		externalservices.GRPCUpsertWithIdempotency("Put", "ledger.Accounts/Put", "id", externalservices.OperationIdempotent),
		externalservices.GRPCRemoveWithIdempotency("Delete", "ledger.Accounts/Delete", "id", externalservices.OperationNotIdempotent),
		externalservices.GRPCRead("Get", "ledger.Accounts/Get", "id"))
	if err != nil {
		t.Fatal(err)
	}
	operations := definition.KernelDefinition().GetEndpoint().GetWrites().GetOperations()
	if operations["Put"].GetIdempotency() != contracts.ExternalServiceOperationIdempotency_Idempotent ||
		operations["Delete"].GetIdempotency() != contracts.ExternalServiceOperationIdempotency_NotIdempotent ||
		operations["Get"].GetIdempotency() != contracts.ExternalServiceOperationIdempotency_Unspecified {
		t.Fatalf("unexpected idempotency: %v", operations)
	}
}

func TestTheDeprecatedGRPCDeclarationsLeaveIdempotencyUnstated(t *testing.T) {
	definition, err := externalservices.Define("Ledger", externalservices.GRPC("https://ledger.example.com"), externalservices.AllowWrites(),
		externalservices.GRPCUpsert("Put", "ledger.Accounts/Put", "id"),       //nolint:staticcheck // the deprecated declaration is the subject
		externalservices.GRPCRemove("Delete", "ledger.Accounts/Delete", "id")) //nolint:staticcheck // the deprecated declaration is the subject
	if err != nil {
		t.Fatal(err)
	}
	for name, operation := range definition.KernelDefinition().GetEndpoint().GetWrites().GetOperations() {
		if operation.GetIdempotency() != contracts.ExternalServiceOperationIdempotency_Unspecified {
			t.Errorf("%s states %v", name, operation.GetIdempotency())
		}
	}
}

func TestAnUnknownGRPCIdempotencyIsRefusedNamingTheOperation(t *testing.T) {
	_, err := externalservices.Define("Ledger", externalservices.GRPC("https://ledger.example.com"),
		externalservices.GRPCUpsertWithIdempotency("PutAccount", "ledger.Accounts/Put", "id", externalservices.Idempotency(0)))
	if !errors.Is(err, faults.ErrInvalidConfiguration) || !strings.Contains(err.Error(), "PutAccount") {
		t.Fatalf("expected a refusal naming the operation, got %v", err)
	}
}
