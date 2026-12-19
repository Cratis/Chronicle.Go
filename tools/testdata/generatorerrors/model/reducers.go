// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package model

//chronicle:readmodel
type Model struct{}

//chronicle:reducer model=Model
type First struct{}

func NewFirst() First { return First{} }

//chronicle:reducer model=Model
type Duplicate struct{}

func NewDuplicate() Duplicate { return Duplicate{} }

//chronicle:reducer model=elsewhere.Model
type Nonlocal struct{}

func NewNonlocal() Nonlocal { return Nonlocal{} }

//chronicle:reducer
type Missing struct{}

func NewMissing() Missing { return Missing{} }
