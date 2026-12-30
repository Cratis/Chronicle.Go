// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package externalservices_test

import (
	"errors"
	"reflect"
	"testing"

	contracts "github.com/cratis/chronicle.go/contracts/externalservices"
	"github.com/cratis/chronicle.go/externalservices"
	"github.com/cratis/chronicle.go/internal/faults"
)

func TestAnOperationDeclaresTheStoredSecretsItUses(t *testing.T) {
	writes := httpService(t,
		externalservices.AllowWrites(),
		externalservices.HTTPPutUpsert("PutOrder", "/orders/{key}",
			externalservices.WithSecretHeader("X-Api-Key", "orders-api-key"),
			externalservices.WithSecretHeader("X-Customer-Token", "customer-{key}-token"),
			externalservices.WithSecretValue("client_secret", "orders-client-secret"),
			externalservices.WithOperationHeader("X-Plain", "visible")),
		externalservices.HTTPDeleteRemove("DeleteOrder", "/orders/{key}", externalservices.WithoutBody(),
			externalservices.WithSecretHeader("X-Api-Key", "orders-api-key")))
	put, remove := writes.GetOperations()["PutOrder"], writes.GetOperations()["DeleteOrder"]
	if !reflect.DeepEqual(put.GetHeaderSecrets(), map[string]string{"X-Api-Key": "orders-api-key", "X-Customer-Token": "customer-{key}-token"}) ||
		!reflect.DeepEqual(put.GetBodySecrets(), map[string]string{"client_secret": "orders-client-secret"}) {
		t.Fatalf("secrets: %v %v", put.GetHeaderSecrets(), put.GetBodySecrets())
	}
	if !reflect.DeepEqual(put.GetHeaders(), map[string]string{"X-Plain": "visible"}) || len(put.GetBodyValues()) != 0 {
		t.Fatalf("a secret must not travel as a fixed value: %v %v", put.GetHeaders(), put.GetBodyValues())
	}
	if !reflect.DeepEqual(remove.GetHeaderSecrets(), map[string]string{"X-Api-Key": "orders-api-key"}) || len(remove.GetBodySecrets()) != 0 {
		t.Fatalf("remove secrets: %v", remove.GetHeaderSecrets())
	}
}

func TestManagedIdentityIsCarriedAsScopeAndOptionalClientID(t *testing.T) {
	for name, tc := range map[string]struct {
		option   externalservices.Option
		clientID string
	}{
		"system assigned": {externalservices.WithManagedIdentity("api://orders/.default"), ""},
		"user assigned":   {externalservices.WithUserAssignedManagedIdentity("api://orders/.default", "client-1"), "client-1"},
	} {
		t.Run(name, func(t *testing.T) {
			definition, err := externalservices.Define("Orders", externalservices.HTTP("https://orders.example.com"), tc.option)
			if err != nil {
				t.Fatal(err)
			}
			http := definition.KernelDefinition().GetEndpoint().GetHttp()
			identity := http.GetManagedIdentity()
			if identity.GetScope() != "api://orders/.default" || identity.GetClientId() != tc.clientID || http.GetAuthorization() != nil {
				t.Fatalf("identity %v, authorization %v", identity, http.GetAuthorization())
			}
		})
	}
}

func TestManagedIdentityAndOtherAuthorizationReplaceEachOtherLastWins(t *testing.T) {
	define := func(options ...externalservices.Option) *contracts.HttpEndpointConfiguration {
		t.Helper()
		definition, err := externalservices.Define("Orders", append([]externalservices.Option{externalservices.HTTP("https://orders.example.com")}, options...)...)
		if err != nil {
			t.Fatal(err)
		}
		return definition.KernelDefinition().GetEndpoint().GetHttp()
	}
	afterToken := define(externalservices.WithBearerToken("t"), externalservices.WithManagedIdentity("s"))
	if afterToken.GetAuthorization() != nil || afterToken.GetManagedIdentity() == nil {
		t.Fatalf("managed identity should replace the token: %v", afterToken)
	}
	for name, option := range map[string]externalservices.Option{
		"bearer": externalservices.WithBearerToken("t"),
		"basic":  externalservices.WithBasicAuth("u", "p"),
		"oauth":  externalservices.WithOAuth("https://a", "id", "secret"),
	} {
		afterManaged := define(externalservices.WithManagedIdentity("s"), option)
		if afterManaged.GetManagedIdentity() != nil || afterManaged.GetAuthorization() == nil {
			t.Fatalf("%s should replace the managed identity: %v", name, afterManaged)
		}
	}
}

func TestManagedIdentityNeedsAScope(t *testing.T) {
	if _, err := externalservices.Define("Orders", externalservices.HTTP("https://orders.example.com"), externalservices.WithManagedIdentity(" ")); !errors.Is(err, faults.ErrInvalidConfiguration) {
		t.Fatalf("blank scope: %v", err)
	}
}
