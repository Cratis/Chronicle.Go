//go:build !race

// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

// This file is left out of race builds: its test spends its time in child go
// processes, which the race detector cannot observe. The ordinary test jobs run it.

package chroniclegen_test

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

const (
	witnessSDK     = "github.com/cratis/chronicle.go"
	witnessVersion = "v0.21.0"
)

func TestInstalledGeneratorRegistersArtifactsInFreshModule(t *testing.T) {
	if testing.Short() {
		t.Skip("builds and runs a fresh consumer module")
	}
	t.Setenv("GONOPROXY", "none")
	t.Setenv("GOPACKAGESDRIVER", "off")
	t.Setenv("GOSUMDB", "off")
	bin := t.TempDir()
	name := "chroniclegen"
	if runtime.GOOS == "windows" {
		name += ".exe"
	}
	witnessGo(t, toolsDir, "build", "-o", filepath.Join(bin, name), "./cmd/chroniclegen")
	dir := t.TempDir()
	write(t, filepath.Join(dir, "go.mod"), []byte("module example.com/consumer\n\ngo 1.26.0\n"))
	write(t, filepath.Join(dir, "go.sum"), read(t, filepath.Join(toolsDir, "go.sum")))
	useLocalWitnessModules(t, dir)

	for _, source := range registrationSources {
		data := read(t, filepath.Join(toolsDir, registrationFixture, source))
		if source == "events.go" {
			data = append(data, []byte("\n//go:generate chroniclegen\n")...)
		}
		write(t, filepath.Join(dir, "registrations", source), data)
	}
	write(t, filepath.Join(dir, "main.go"), []byte(witnessMain))
	t.Setenv("GOFLAGS", "-mod=mod")
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	witnessGo(t, dir, "generate", "./...")
	witnessGo(t, dir, "build", "./...")
	witnessGo(t, dir, "vet", "./...")

	const want = `event OrderConfirmed 1
event OrderPlaced 1
event SubscriptionChanged 1
event SubscriptionChanged 2
event payments.paid 1
model example.com/consumer/registrations.PaymentSummary 1
model orders.summary 2
reactor confirm-orders
reactor example.com/consumer/registrations.AuditPayments
reducer example.com/consumer/registrations.PaymentReducer
reducer orders.reducer
`
	if got := witnessGo(t, dir, "run", "."); got != want {
		t.Errorf("consumer registered:\n%s\nwant:\n%s", got, want)
	}
}

// Reuse the pinned tools module's SDK graph and extracted module sources. The
// consumer does not need a proxy, checksum service, or workspace to resolve it.
func useLocalWitnessModules(t *testing.T, dir string) {
	t.Helper()
	const template = "{{with .Module}}{{.Path}} {{.Version}} {{.Dir}}{{end}}"
	modules := witnessGo(t, toolsDir, "list", "-deps", "-f", template, witnessSDK)
	args := []string{"mod", "edit"}
	seen := make(map[string]bool)
	for line := range strings.Lines(modules) {
		if strings.TrimSpace(line) == "" {
			continue
		}
		path, rest, _ := strings.Cut(strings.TrimSpace(line), " ")
		if seen[path] {
			continue
		}
		seen[path] = true
		version, local, _ := strings.Cut(rest, " ")
		if version == "" || !filepath.IsAbs(local) {
			t.Fatalf("module %q has no resolved version or local source", path)
		}
		if path == witnessSDK && version != witnessVersion {
			t.Fatalf("tools use SDK %s, want %s", version, witnessVersion)
		}
		args = append(args, "-require="+path+"@"+version, "-replace="+path+"@"+version+"="+local)
	}
	witnessGo(t, dir, args...)
}

func witnessGo(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), "go", args...)
	cmd.Dir = dir
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	output, err := cmd.Output()
	if err != nil {
		t.Fatalf("go %s: %v\n%s%s", strings.Join(args, " "), err, output, &stderr)
	}
	return string(output)
}

const witnessMain = `package main

import (
	"fmt"
	"slices"

	"example.com/consumer/registrations"
	chronicle "github.com/cratis/chronicle.go"
)

func main() {
	registry := chronicle.NewRegistry()
	if _, err := registrations.RegisterChronicleArtifacts(registry); err != nil {
		panic(err)
	}
	client, err := chronicle.NewClient(chronicle.WithRegistry(registry))
	if err != nil {
		panic(err)
	}
	defer client.Close()
	artifacts, err := client.Artifacts("witness")
	if err != nil {
		panic(err)
	}
	ids := registeredIDs(artifacts)
	slices.Sort(ids)
	for _, id := range ids {
		fmt.Println(id)
	}
}

func registeredIDs(artifacts chronicle.Artifacts) []string {
	var ids []string
	for _, event := range artifacts.Events.Descriptors() {
		ref := event.Ref()
		ids = append(ids, fmt.Sprintf("event %s %d", ref.ID, ref.Generation))
	}
	for _, model := range artifacts.ReadModels.Descriptors() {
		ids = append(ids, fmt.Sprintf("model %s %d", model.Identifier(), model.Generation()))
	}
	for _, reactor := range artifacts.Reactors {
		ids = append(ids, fmt.Sprintf("reactor %s", reactor.Identifier()))
	}
	for _, reducer := range artifacts.Reducers {
		ids = append(ids, fmt.Sprintf("reducer %s", reducer.Identifier()))
	}
	return ids
}
`
