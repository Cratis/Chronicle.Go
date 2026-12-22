// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package serialization_test

import (
	"errors"
	"reflect"
	"testing"

	chronicle "github.com/cratis/chronicle.go"
	"github.com/cratis/chronicle.go/serialization"
)

type namedBinaryArray [][]byte
type binaryArrayDeclaration struct{ Chunks [][]byte }

func TestBinaryArrayArtifactRegistration(t *testing.T) {
	if _, err := chronicle.RegisterEvent[binaryArrayDeclaration](chronicle.NewRegistry()); err != nil {
		t.Fatal(err)
	}
	if _, err := chronicle.RegisterReadModel[binaryArrayDeclaration](chronicle.NewRegistry()); err != nil {
		t.Fatal(err)
	}
}

func TestUnqualifiedBinaryArraysFailBeforeRegistration(t *testing.T) {
	for _, value := range []any{
		struct{ Chunks namedBinaryArray }{},
		struct{ Chunks []binaryNamed }{},
		struct{ Chunks []*[]byte }{},
		struct{ Chunks *[][]byte }{},
		struct{ Chunks [1][]byte }{},
		struct{ Chunks [][][]byte }{},
		struct{ Chunks map[string][][]byte }{},
		struct{ Nested struct{ Chunks [][]byte } }{},
		struct {
			Chunks [][]byte `chronicle:"pii"`
		}{},
		struct {
			Chunks [][]byte `chronicle:"encrypted"`
		}{},
		struct {
			Chunks [][]byte `chronicle:"index"`
		}{},
		struct {
			Chunks [][]byte `chronicle:"unique"`
		}{},
		struct {
			Chunks [][]byte `chronicle:"subject"`
		}{},
	} {
		t.Run(reflect.TypeOf(value).String(), func(t *testing.T) {
			if _, err := serialization.Compile(reflect.TypeOf(value)); !errors.Is(err, chronicle.ErrUnsupported) {
				t.Fatalf("unsafe binary array event admitted: %v", err)
			}
			if _, err := serialization.CompileReadModel(reflect.TypeOf(value)); !errors.Is(err, chronicle.ErrUnsupported) {
				t.Fatalf("unsafe binary array model admitted: %v", err)
			}
		})
	}
}

func TestBinaryArrayRoundTrip(t *testing.T) {
	for name, compile := range map[string]func(reflect.Type, ...serialization.NamingPolicy) (*serialization.Plan, error){
		"event": serialization.Compile, "model": serialization.CompileReadModel,
	} {
		t.Run(name, func(t *testing.T) {
			plan, err := compile(reflect.TypeFor[binaryArrayDeclaration]())
			if err != nil {
				t.Fatal(err)
			}
			for _, tc := range []struct {
				name, wire  string
				input, want [][]byte
			}{
				{"nil slice", `{}`, nil, [][]byte{}},
				{"empty slice", `{"Chunks":[]}`, [][]byte{}, [][]byte{}},
				{"empty and nil elements", `{"Chunks":["AQ==","",""]}`, [][]byte{{1}, {}, nil}, [][]byte{{1}, {}, {}}},
			} {
				t.Run(tc.name, func(t *testing.T) {
					wire, err := plan.Marshal(binaryArrayDeclaration{Chunks: tc.input})
					if err != nil || string(wire) != tc.wire {
						t.Fatalf("marshal = %s, %v; want %s", wire, err, tc.wire)
					}
					var got binaryArrayDeclaration
					if err := plan.Unmarshal(wire, &got); err != nil || !reflect.DeepEqual(got.Chunks, tc.want) {
						t.Fatalf("unmarshal = %#v, %v; want %#v", got.Chunks, err, tc.want)
					}
				})
			}
			for input, want := range map[string][][]byte{`{"Chunks":[null]}`: {{}}, `{"Chunks":null}`: {}} {
				var got binaryArrayDeclaration
				if err := plan.Unmarshal([]byte(input), &got); err != nil || !reflect.DeepEqual(got.Chunks, want) {
					t.Fatalf("unmarshal %s = %#v, %v; want %#v", input, got.Chunks, err, want)
				}
			}
			for _, input := range []string{`{"Chunks":["AR=="]}`, `{"Chunks":[" AQ=="]}`, `{"Chunks":[[1]]}`} {
				if err := plan.Unmarshal([]byte(input), new(binaryArrayDeclaration)); !errors.Is(err, chronicle.ErrProtocol) {
					t.Fatalf("unmarshal %s = %v; want protocol error", input, err)
				}
			}
		})
	}
}
