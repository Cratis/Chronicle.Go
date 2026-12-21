// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

// Command chroniclegen generates explicit registrations for Chronicle markers.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"

	"github.com/cratis/chronicle.go/tools/internal/chroniclegen"
)

func main() {
	os.Exit(run(context.Background(), os.Args[1:], os.Stderr))
}

func run(ctx context.Context, args []string, stderr io.Writer) int {
	config := chroniclegen.Config{Stderr: stderr}
	flags := flag.NewFlagSet("chroniclegen", flag.ContinueOnError)
	flags.SetOutput(stderr)
	flags.Usage = func() {
		_, _ = fmt.Fprintln(stderr, "Usage: chroniclegen [-dir DIR] [-tags a,b] [-check] [patterns...]")
		flags.PrintDefaults()
	}
	flags.StringVar(&config.Dir, "dir", "", "working directory (default current directory)")
	flags.StringVar(&config.Tags, "tags", "", "comma-separated build tags")
	flags.BoolVar(&config.Check, "check", false, "report missing or stale output without writing files")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	config.Patterns = flags.Args()
	if err := chroniclegen.Generate(ctx, config); err != nil {
		if !errors.Is(err, chroniclegen.ErrDiagnostics) {
			_, _ = fmt.Fprintln(stderr, "chroniclegen:", err)
		}
		return 1
	}
	return 0
}
