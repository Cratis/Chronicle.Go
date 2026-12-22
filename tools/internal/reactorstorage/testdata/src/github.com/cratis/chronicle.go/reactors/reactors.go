// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package reactors

type Declaration struct{}
type Option func(*struct{})

func Define[R any](factory any, options ...Option) (Declaration, error) { return Declaration{}, nil }
func Replay(methods ...string) Option                                   { return nil }
