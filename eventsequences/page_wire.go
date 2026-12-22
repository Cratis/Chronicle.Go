// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package eventsequences

import (
	"fmt"

	"github.com/cratis/chronicle.go/contracts/sequences"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/internal/faults"
	"github.com/cratis/chronicle.go/internal/wire"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// Chronicle 19.261.2 (3bbb50e01b3a02574316b97bb47823b37ef2b8e7),
// Source/Kernel/Contracts/Sequences/IEventSequences.cs: protobuf-net uses
// nullable uint64 for PageRequest.From (4), PageRequest.Until (7) and
// EventSequencePageResponse.Next (2). The pinned sequences.proto descriptor
// lacks scalar presence. Explicit zero is not an absent bound. No upstream
// paging wire vectors were found at this pin; see the local wire fixture spec.
func setPageBound(request *sequences.PageRequest, field protoreflect.Name, bound *events.SequenceNumber, target *uint64) error {
	if bound == nil {
		return nil
	}
	if !bound.IsActualValue() {
		return fmt.Errorf("%w: reserved page bound", faults.ErrInvalidConfiguration)
	}
	*target = uint64(*bound)
	if *target == 0 {
		return wire.PresentZero(request, field)
	}
	return nil
}

// The call-local codec records whether the kernel actually sent Next: a zero
// continuation is valid in a backward read, and proto3 loses its presence.
type pageCodec struct{ hasNext bool }

func (*pageCodec) Name() string { return "proto" }

func (*pageCodec) Marshal(value any) ([]byte, error) {
	return proto.Marshal(value.(*sequences.PageRequest))
}

func (c *pageCodec) Unmarshal(data []byte, value any) error {
	response := value.(*sequences.QueryResult_EventSequencePageResponse)
	if err := proto.Unmarshal(data, response); err != nil {
		return err
	}
	c.hasNext = false
	if response.Data != nil && response.Data.Next == 0 {
		// QueryResult.Data is field 6; EventSequencePageResponse.Next is field 2.
		for page := range pageWireFields(data, 6, protowire.BytesType) {
			for range pageWireFields(page, 2, protowire.VarintType) {
				c.hasNext = true
				return nil
			}
		}
	}
	return nil
}

// pageWireFields visits only fields at this message level, not nested events.
func pageWireFields(data []byte, field protowire.Number, kind protowire.Type) func(func([]byte) bool) {
	return func(yield func([]byte) bool) {
		for len(data) > 0 {
			number, wireType, tagSize := protowire.ConsumeTag(data)
			if tagSize < 0 {
				return
			}
			data = data[tagSize:]
			size := protowire.ConsumeFieldValue(number, wireType, data)
			if size < 0 {
				return
			}
			if number == field && wireType == kind {
				payload := data[:size]
				if kind == protowire.BytesType {
					payload, _ = protowire.ConsumeBytes(payload)
				}
				if !yield(payload) {
					return
				}
			}
			data = data[size:]
		}
	}
}
