// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package externalservices_test

import (
	"net/http"
	"reflect"
	"testing"

	contracts "github.com/cratis/chronicle.go/contracts/externalservices"
	"github.com/cratis/chronicle.go/externalservices"
)

func TestARouteCanUseThePartsOfACompositeKey(t *testing.T) {
	writes := httpService(t,
		externalservices.AllowWrites(),
		externalservices.HTTPRead("GetMember", http.MethodGet, "/groups/{group}/members/{member}"),
		externalservices.HTTPRemove("DeleteMember", http.MethodDelete, "/groups/{group}/members?group={group}&member={member}", externalservices.WithoutBody()))
	if writes.GetOperations()["GetMember"].GetRoute() != "/groups/{group}/members/{member}" || len(writes.GetOperations()) != 2 {
		t.Fatalf("unexpected writes: %v", writes)
	}
}

func TestAnOperationShapesTheRequestAndSelectsTheInstance(t *testing.T) {
	writes := httpService(t,
		externalservices.AllowWrites(),
		externalservices.HTTPUpsert("PatchMember", http.MethodPatch, "/groups/{group}/members/{member}",
			externalservices.WithPatchBody(),
			externalservices.WithRenamedProperty("display_name", "DisplayName"),
			externalservices.WithOmittedProperty("Id"),
			externalservices.WithBodyValue("source", "chronicle"),
			externalservices.WithSecretValue("password", "member-password")),
		externalservices.HTTPRead("ListMembers", http.MethodGet, "/groups/{group}/members",
			externalservices.WithResponsePath("items"),
			externalservices.WithResponseMatch("id", "{member}")),
		externalservices.HTTPUpsert("MergeMember", http.MethodPatch, "/m/{key}", externalservices.WithMergePatchBody()))
	patch, list, merge := writes.GetOperations()["PatchMember"], writes.GetOperations()["ListMembers"], writes.GetOperations()["MergeMember"]
	if patch.GetBody() != contracts.ExternalServiceOperationBody_Patch || merge.GetBody() != contracts.ExternalServiceOperationBody_MergePatch {
		t.Fatalf("body kinds: %v %v", patch.GetBody(), merge.GetBody())
	}
	if !reflect.DeepEqual(patch.GetBodyMap(), map[string]string{"display_name": "DisplayName"}) || !reflect.DeepEqual(patch.GetBodyOmit(), []string{"Id"}) {
		t.Fatalf("renames and omissions: %v %v", patch.GetBodyMap(), patch.GetBodyOmit())
	}
	if !reflect.DeepEqual(patch.GetBodyValues(), map[string]string{"source": "chronicle"}) || !reflect.DeepEqual(patch.GetBodySecrets(), map[string]string{"password": "member-password"}) {
		t.Fatalf("values: %v", patch.GetBodyValues())
	}
	if list.GetResponsePath() != "items" || !reflect.DeepEqual(list.GetResponseMatch(), map[string]string{"id": "{member}"}) {
		t.Fatalf("response selection: %v %v", list.GetResponsePath(), list.GetResponseMatch())
	}
}
