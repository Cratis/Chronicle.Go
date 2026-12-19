// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package projections_test

import (
	"strings"
	"testing"

	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/projections"
	"github.com/cratis/chronicle.go/readmodels"
	"github.com/cratis/chronicle.go/serialization"
	"google.golang.org/protobuf/proto"
)

type ProtectedContact struct {
	Email string `json:"email" chronicle:"pii"`
}

type ProtectedContactsByKey struct {
	ID       string                       `json:"id"`
	Contacts map[string]ProtectedContact  `json:"contacts"`
	Pointers map[string]*ProtectedContact `json:"pointers"`
}

type PlainContact struct {
	Email string `json:"email"`
}

type PlainContactsByKey struct {
	ID       string                   `json:"id"`
	Contacts map[string]PlainContact  `json:"contacts"`
	Pointers map[string]*PlainContact `json:"pointers"`
}

type MappedContact struct {
	Email string `json:"email" chronicle:"pii;set(ItemRegistered,from=Name)"`
}

type MappedContactsByKey struct {
	ID       string                   `json:"id"`
	Contacts map[string]MappedContact `json:"contacts"`
}

type ProtectedContactList struct {
	ID       string             `json:"id"`
	Contacts []ProtectedContact `json:"contacts"`
}

func TestProtectedMapValueStructsCompileInModelBoundProjections(t *testing.T) {
	event, err := events.Define[ItemRegistered]()
	if err != nil {
		t.Fatal(err)
	}
	catalog, err := events.NewCatalog(event.Descriptor())
	if err != nil {
		t.Fatal(err)
	}
	mapped, err := readmodels.Define[ProtectedContactsByKey](readmodels.WithIdentifier("contacts"))
	if err != nil {
		t.Fatal(err)
	}
	listed, err := readmodels.Define[ProtectedContactList]()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := projections.Compile(projections.ModelBound(listed, projections.FromEvent(event)), catalog); err != nil {
		t.Fatalf("collection element protection failed as a projection declaration: %v", err)
	}
	protected, err := projections.Compile(projections.ModelBound(mapped, projections.WithIdentifier("contacts"), projections.FromEvent(event)), catalog)
	if err != nil {
		t.Fatalf("map value protection failed as a projection declaration: %v", err)
	}
	plainModel, err := readmodels.Define[PlainContactsByKey](readmodels.WithIdentifier("contacts"))
	if err != nil {
		t.Fatal(err)
	}
	plain, err := projections.Compile(projections.ModelBound(plainModel, projections.WithIdentifier("contacts"), projections.FromEvent(event)), catalog)
	if err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(protected.KernelDefinition(), plain.KernelDefinition()) {
		t.Fatalf("map value protection changed the projection definition: %v != %v", protected.KernelDefinition(), plain.KernelDefinition())
	}
	if !serialization.NestedCollectionProtection(protected.Model().Schema()) {
		t.Fatal("map value protection is missing from the read model schema")
	}
}

func TestProjectionDeclarationsInMapValueStructsStillNeedANode(t *testing.T) {
	event, err := events.Define[ItemRegistered]()
	if err != nil {
		t.Fatal(err)
	}
	catalog, err := events.NewCatalog(event.Descriptor())
	if err != nil {
		t.Fatal(err)
	}
	model, err := readmodels.Define[MappedContactsByKey]()
	if err != nil {
		t.Fatal(err)
	}
	_, err = projections.Compile(projections.ModelBound(model, projections.FromEvent(event)), catalog)
	if err == nil || !strings.Contains(err.Error(), "nested declarations require children or nested") {
		t.Fatalf("mapping in a map value struct was not refused: %v", err)
	}
}
