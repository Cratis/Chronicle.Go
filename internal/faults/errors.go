// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package faults

import "errors"

var (
	ErrClosed               = errors.New("chronicle: client closed")
	ErrUnsupported          = errors.New("chronicle: unsupported capability")
	ErrNotRegistered        = errors.New("chronicle: event type not registered")
	ErrInvalidConfiguration = errors.New("chronicle: invalid configuration")
	ErrProtocol             = errors.New("chronicle: invalid kernel response")
	ErrSessionLost          = errors.New("chronicle: kernel no longer knows the connection")
)

// BeforeDispatch marks a locally rejected operation, known not to have reached Invoke.
type BeforeDispatch struct {
	Cause error
	// Reconnecting is set only when admission found no live generation
	// while supervision was recovering a nonterminal connection.
	Reconnecting bool
}

func (e *BeforeDispatch) Error() string { return e.Cause.Error() }
func (e *BeforeDispatch) Unwrap() error { return e.Cause }
