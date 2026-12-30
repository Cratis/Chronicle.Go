// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package captures_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/cratis/chronicle.go/captures"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/internal/faults"
)

func buildWith(t *testing.T, source captures.Source) (string, error) {
	t.Helper()
	event, err := events.Define[StatusChanged](events.WithID("InvoiceStatusChanged"))
	if err != nil {
		t.Fatal(err)
	}
	d, err := new(captures.Builder).From(source).Key("id").Append(captures.Append(event, captures.PropertyChanges("status"), nil)).Build("InvoiceCapture")
	return d.Declaration(), err
}

func TestAPISourceRendersResponsePathPagingAndPages(t *testing.T) {
	for name, tc := range map[string]struct {
		source captures.Source
		want   string
	}{
		"token": {captures.API("InvoicingApi", "/invoices", "10m").SelectFromResponse("data.items").PagedByNextToken("meta.cursor", "after").MaxPages(20),
			"    route /invoices\n    poll 10m\n    response data.items\n    paging token meta.cursor as after\n    pages 20\n"},
		"url":              {captures.API("InvoicingApi", "", "").PagedByNextURL("paging.next"), "    api InvoicingApi\n    paging url paging.next\n"},
		"link":             {captures.API("InvoicingApi", "", "").PagedByLinkHeader(), "    api InvoicingApi\n    paging link\n"},
		"response":         {captures.API("InvoicingApi", "", "").SelectFromResponse("items"), "    api InvoicingApi\n    response items\n"},
		"last paging wins": {captures.API("InvoicingApi", "", "").PagedByLinkHeader().PagedByNextURL("next"), "    api InvoicingApi\n    paging url next\n"},
	} {
		t.Run(name, func(t *testing.T) {
			got, err := buildWith(t, tc.source)
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(got, tc.want) {
				t.Fatalf("declaration =\n%s\nwant to contain\n%s", got, tc.want)
			}
		})
	}
}

func TestSourceSettingsAreImmutableValues(t *testing.T) {
	base := captures.API("InvoicingApi", "", "")
	_ = base.PagedByLinkHeader()
	got, err := buildWith(t, base)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(got, "paging") {
		t.Fatalf("a derived source changed its origin:\n%s", got)
	}
}

func TestResponsePagingAndPagesAreRefusedWhenMalformedOrMisplaced(t *testing.T) {
	api := captures.API("InvoicingApi", "", "")
	for name, source := range map[string]captures.Source{
		"blank response":        api.SelectFromResponse(" "),
		"multiline response":    api.SelectFromResponse("a\nkey injected"),
		"spaces in url path":    api.PagedByNextURL("a b"),
		"blank token parameter": api.PagedByNextToken("meta.cursor", ""),
		"zero pages":            api.PagedByLinkHeader().MaxPages(0),
		"pages without paging":  api.MaxPages(5),
		"webhook":               captures.Webhook("/x").PagedByLinkHeader(),
		"message":               captures.MessageTopic("t").SelectFromResponse("a"),
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := buildWith(t, source); !errors.Is(err, faults.ErrInvalidConfiguration) {
				t.Fatalf("err = %v, want invalid configuration", err)
			}
		})
	}
}
