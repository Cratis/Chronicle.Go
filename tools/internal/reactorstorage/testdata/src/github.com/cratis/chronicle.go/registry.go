// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chronicle

import "github.com/cratis/chronicle.go/reactors"

type Registry struct{}

func RegisterReactor[R any](registry *Registry, factory any, options ...reactors.Option) error {
	return nil
}
