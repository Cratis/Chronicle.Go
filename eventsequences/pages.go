// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package eventsequences

import (
	"context"
	"fmt"
	"strings"

	"github.com/cratis/chronicle.go/contracts/sequences"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/internal/faults"
	"github.com/cratis/chronicle.go/internal/kernelcapability"
	"github.com/cratis/chronicle.go/internal/wire"
	"google.golang.org/grpc"
)

// PageFilter narrows a page before the page limit. Its zero value matches all events.
// Routing and event type selection use the same rules as TailFilter.
type PageFilter struct {
	ScopeFilter
	// Tags matches any of the supplied ordinary tags. Empty sets do not narrow.
	Tags []events.Tag
}

// PageRequest selects an inclusive keyset page. Bounds and filter data are
// borrowed during the read and must not be modified until it returns.
type PageRequest struct {
	// From is the inclusive start; nil starts at the beginning or tail.
	From *events.SequenceNumber
	// Count is the maximum events to return, between 1 and 1000 inclusive.
	Count int
	// Backward reads newest first. The zero value reads oldest first.
	Backward bool
	// Until is the inclusive stop in the read direction; nil is unbounded.
	Until  *events.SequenceNumber
	Filter PageFilter
}

// ForwardPage starts an oldest-first page at from (nil starts at the beginning).
func ForwardPage(from *events.SequenceNumber, count int, filter PageFilter) PageRequest {
	return PageRequest{From: from, Count: count, Filter: filter}
}

// BackwardPage starts a newest-first page at from (nil starts at the tail).
func BackwardPage(from *events.SequenceNumber, count int, filter PageFilter) PageRequest {
	return PageRequest{From: from, Count: count, Backward: true, Filter: filter}
}

// Page contains caller-owned events in read order and their continuation.
type Page struct {
	Events []events.Appended
	// Next is the inclusive start of the next page, or nil when no more events
	// match. It may point to position zero or to a gap, not necessarily an event.
	Next *events.SequenceNumber
}

// ReadPage reads one bounded page, not a snapshot or a live subscription. To
// continue, set the request's From to the returned Next and keep its other
// parameters. Reversed bounds return an empty page. Invalid requests return an
// error matching chronicle.ErrInvalidConfiguration before dispatch. Kernels
// without Page (introduced in 19.115) return chronicle.ErrUnsupported.
func (s *Sequence) ReadPage(ctx context.Context, request PageRequest) (Page, error) {
	if err := ctx.Err(); err != nil {
		return Page{}, err
	}
	rpc, err := request.toWire()
	if err != nil {
		return Page{}, err
	}
	rpc.EventStore, rpc.Namespace, rpc.EventSequenceId = string(s.store), string(s.namespace), string(s.id)
	codec := &pageCodec{}
	ctx, receipt := kernelcapability.WithReceipt(ctx, sequences.EventSequences_Page_FullMethodName)
	response, err := s.service.Page(ctx, rpc, grpc.ForceCodec(codec))
	if err != nil {
		return Page{}, wire.RPCError(err)
	}
	return s.pageResult(response, codec.hasNext, request, receipt.GenerationRelease())
}

// ReadLatest reads up to count matching events, newest first, from the sequence
// tail. Supply at most one filter; with none it matches all events. The result's
// Next can be used with BackwardPage to read older matching events.
func (s *Sequence) ReadLatest(ctx context.Context, count int, filter ...PageFilter) (Page, error) {
	request := BackwardPage(nil, count, PageFilter{})
	switch len(filter) {
	case 0:
	case 1:
		request.Filter = filter[0]
	default:
		return Page{}, fmt.Errorf("%w: at most one page filter is supported", faults.ErrInvalidConfiguration)
	}
	return s.ReadPage(ctx, request)
}

func (r PageRequest) toWire() (*sequences.PageRequest, error) {
	if r.Count < 1 || r.Count > 1000 {
		return nil, fmt.Errorf("%w: page count must be between 1 and 1000", faults.ErrInvalidConfiguration)
	}
	filter, err := normalizeReadFilter(r.Filter.ScopeFilter)
	if err != nil {
		return nil, err
	}
	tags := make([]string, 0, len(r.Filter.Tags))
	for _, tag := range r.Filter.Tags {
		if strings.Contains(string(tag), ",") {
			return nil, fmt.Errorf("%w: page tag cannot contain a comma", faults.ErrInvalidConfiguration)
		}
		if tag == "" || strings.TrimSpace(string(tag)) != string(tag) {
			return nil, fmt.Errorf("%w: page tag cannot be blank or padded", faults.ErrInvalidConfiguration)
		}
		tags = append(tags, string(tag))
	}
	rpc := &sequences.PageRequest{Count: int32(r.Count), Backward: r.Backward,
		EventSourceId: stringValue(filter.SourceID), EventSourceType: stringValue(filter.SourceType),
		EventStreamType: stringValue(filter.StreamType), EventStreamId: stringValue(filter.StreamID),
		EventTypeIds: typeIDs(filter.EventTypes), Tags: strings.Join(tags, ",")}
	if err = setPageBound(rpc, "From", r.From, &rpc.From); err != nil {
		return nil, err
	}
	if err = setPageBound(rpc, "Until", r.Until, &rpc.Until); err != nil {
		return nil, err
	}
	return rpc, nil
}

func (s *Sequence) pageResult(response *sequences.QueryResult_EventSequencePageResponse, hasNext bool, request PageRequest, proof kernelcapability.GenerationRelease) (Page, error) {
	if err := wire.CheckEnvelope(response); err != nil {
		return Page{}, err
	}
	data := response.Data
	if data == nil || len(data.Events) > request.Count {
		return Page{}, faults.ErrProtocol
	}
	loaded, err := s.pageEvents(data.Events, request, proof)
	if err != nil {
		return Page{}, err
	}
	next, err := pageContinuation(data.Next, hasNext)
	if err != nil {
		return Page{}, err
	}
	if next != nil && (len(loaded) == 0 || !request.precedes(loaded[len(loaded)-1].Context.SequenceNumber, *next) || !request.contains(*next)) {
		return Page{}, fmt.Errorf("%w: page continuation outside requested order or bounds", faults.ErrProtocol)
	}
	return Page{Events: loaded, Next: next}, nil
}

func (s *Sequence) pageEvents(data []*sequences.AppendedEventResponse, request PageRequest, proof kernelcapability.GenerationRelease) ([]events.Appended, error) {
	result := make([]events.Appended, len(data))
	for i, event := range data {
		converted, err := s.appended(event, proof)
		if err != nil {
			return nil, fmt.Errorf("chronicle: read page event %d: %w", i, err)
		}
		position := converted.Context.SequenceNumber
		if !request.contains(position) || (i > 0 && !request.precedes(result[i-1].Context.SequenceNumber, position)) {
			return nil, fmt.Errorf("%w: event outside requested page order or bounds", faults.ErrProtocol)
		}
		result[i] = converted
	}
	return result, nil
}

func pageContinuation(value uint64, present bool) (*events.SequenceNumber, error) {
	if !present && value == 0 {
		return nil, nil
	}
	next := events.SequenceNumber(value)
	if !next.IsActualValue() {
		return nil, faults.ErrProtocol
	}
	return &next, nil
}

func (r PageRequest) contains(position events.SequenceNumber) bool {
	from := r.From == nil || !r.precedes(position, *r.From)
	until := r.Until == nil || !r.precedes(*r.Until, position)
	return from && until
}

func (r PageRequest) precedes(a, b events.SequenceNumber) bool {
	if r.Backward {
		return a > b
	}
	return a < b
}
