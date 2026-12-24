// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package externalservices_test

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	contracts "github.com/cratis/chronicle.go/contracts/externalservices"
	"github.com/cratis/chronicle.go/externalservices"
	"github.com/cratis/chronicle.go/internal/faults"
)

func TestGRPCWithoutDescriptorSetSendsNoSchemaSoTheKernelUsesReflection(t *testing.T) {
	definition, err := externalservices.Define("Spectrum", externalservices.GRPC("https://spectrum.example.com"))
	if err != nil {
		t.Fatal(err)
	}
	if schema := definition.KernelDefinition().GetEndpoint().GetSchema(); schema != nil {
		t.Fatalf("expected no schema, got %v", schema)
	}
}

func TestGRPCWithDescriptorSetSendsItAsTheSchema(t *testing.T) {
	set := []byte{10, 20, 30}
	definition, err := externalservices.Define("Spectrum", externalservices.GRPC("https://spectrum.example.com"), externalservices.WithDescriptorSet(set))
	if err != nil {
		t.Fatal(err)
	}
	schema := definition.KernelDefinition().GetEndpoint().GetSchema()
	if schema.GetSource() != contracts.GrpcSchemaSource_Descriptor {
		t.Fatalf("expected the descriptor source, got %v", schema.GetSource())
	}
	if !bytes.Equal(schema.GetFileDescriptorSet(), set) {
		t.Fatalf("expected the descriptor set, got %v", schema.GetFileDescriptorSet())
	}
}

func TestDescriptorSetIsCopiedWhenTheOptionIsMade(t *testing.T) {
	set := []byte{1, 2, 3}
	option := externalservices.WithDescriptorSet(set)
	set[0] = 99
	definition, err := externalservices.Define("Spectrum", externalservices.GRPC("https://spectrum.example.com"), option)
	if err != nil {
		t.Fatal(err)
	}
	if got := definition.KernelDefinition().GetEndpoint().GetSchema().GetFileDescriptorSet(); got[0] != 1 {
		t.Fatalf("the caller's later change reached the definition: %v", got)
	}
}

func TestDescriptorSetFileIsReadWhenTheOptionIsApplied(t *testing.T) {
	path := filepath.Join(t.TempDir(), "spectrum.desc")
	if err := os.WriteFile(path, []byte{7, 8, 9}, 0o600); err != nil {
		t.Fatal(err)
	}
	definition, err := externalservices.Define("Spectrum", externalservices.GRPC("https://spectrum.example.com"), externalservices.WithDescriptorSetFile(path))
	if err != nil {
		t.Fatal(err)
	}
	if got := definition.KernelDefinition().GetEndpoint().GetSchema().GetFileDescriptorSet(); !bytes.Equal(got, []byte{7, 8, 9}) {
		t.Fatalf("expected what the file holds, got %v", got)
	}
}

func TestMissingDescriptorSetFileFailsNamingThePath(t *testing.T) {
	path := filepath.Join(t.TempDir(), "missing.desc")
	_, err := externalservices.Define("Spectrum", externalservices.GRPC("https://spectrum.example.com"), externalservices.WithDescriptorSetFile(path))
	if !errors.Is(err, faults.ErrInvalidConfiguration) {
		t.Fatalf("expected an invalid configuration, got %v", err)
	}
	if !strings.Contains(err.Error(), "missing.desc") {
		t.Fatalf("expected the path in the error, got %v", err)
	}
}

func TestReflectionUndoesADescriptorSet(t *testing.T) {
	definition, err := externalservices.Define("Spectrum", externalservices.GRPC("https://spectrum.example.com"), externalservices.WithDescriptorSet([]byte{1}), externalservices.WithReflection())
	if err != nil {
		t.Fatal(err)
	}
	if schema := definition.KernelDefinition().GetEndpoint().GetSchema(); schema != nil {
		t.Fatalf("expected no schema after going back to reflection, got %v", schema)
	}
}

func TestEmptyDescriptorSetIsInvalid(t *testing.T) {
	_, err := externalservices.Define("Spectrum", externalservices.GRPC("https://spectrum.example.com"), externalservices.WithDescriptorSet(nil))
	if !errors.Is(err, faults.ErrInvalidConfiguration) {
		t.Fatalf("expected an invalid configuration, got %v", err)
	}
}

func TestDescriptorSetOnAnEndpointThatIsNotGRPCIsInvalid(t *testing.T) {
	_, err := externalservices.Define("Api", externalservices.HTTP("https://api.example.com"), externalservices.WithDescriptorSet([]byte{1}))
	if !errors.Is(err, faults.ErrInvalidConfiguration) {
		t.Fatalf("expected an invalid configuration, got %v", err)
	}
}
