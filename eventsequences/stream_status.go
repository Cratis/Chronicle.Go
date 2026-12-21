// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package eventsequences

import (
	"context"

	queries "github.com/cratis/chronicle.go/contracts/eventsequences"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/internal/wire"
)

// IsStreamCompleted reports whether CompleteStream has closed the stream type/ID
// pair in this sequence. Like the C# client, an empty type means All and an empty
// ID means Default; the default stream cannot be completed, so it reports false.
// A pair that was never completed, or never used, reports false. It is a read:
// it does not complete, reopen or reserve the stream, and a completion that lands
// after it returns is not reflected. Envelope failures return chronicle.EnvelopeError
// and a missing response wraps ErrProtocol; transport errors are returned unchanged.
func (s *Sequence) IsStreamCompleted(ctx context.Context, streamType events.StreamType, streamID events.StreamID) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if streamType == "" {
		streamType = events.AllStreamTypes
	}
	if streamID == "" {
		streamID = events.DefaultStreamID
	}
	response, err := queries.NewEventSequenceQueriesClient(s.conn).IsStreamCompleted(ctx, &queries.IsStreamCompletedRequest{
		EventStore: string(s.store), Namespace: string(s.namespace), EventSequenceId: string(s.id),
		EventStreamType: string(streamType), EventStreamId: string(streamID),
	})
	if err != nil {
		return false, err
	}
	if err = wire.CheckEnvelope(response); err != nil {
		return false, err
	}
	return response.Data, nil
}
