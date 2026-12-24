<!-- Copyright (c) Cratis. All rights reserved. -->
<!-- Licensed under the MIT license. See LICENSE file in the project root for full license information. -->

# Development kernel fixture

Start a disposable Chronicle development kernel from a Go integration test, use it
through the port Docker assigns, and dispose of it in the right order.

Chronicle.Go owns this recipe, its kernel pin and its lifecycle rules. It is source to
copy, not a supported import: the `recipes` module is never published. The non-test
files import only [Testcontainers for Go](https://golang.testcontainers.org/) and the
standard library, so a project that uses another Chronicle client can copy them
unchanged. The tagged tests cover only a Chronicle.Go consumer. The Arc consumer witness
has not been done.

## Start a kernel and connect

```go
kernel, err := kernelfixture.Start(ctx)
if err != nil {
    t.Fatal(err)
}
t.Cleanup(func() {
    // t.Context() is already canceled when cleanup runs.
    if err := kernel.Close(context.Background()); err != nil {
        t.Error(err)
    }
})

client, err := chronicle.Dial(ctx,
    chronicle.WithConnectionString(kernel.Endpoint()),
    chronicle.WithTLS(kernel.TLSConfig()),
    chronicle.WithRegistry(registry))
if err != nil {
    t.Fatal(err)
}
if err := kernel.OnClose(client.CloseContext); err != nil {
    t.Fatal(errors.Join(err, client.Close()))
}
```

[integration_test.go](integration_test.go) holds the complete, compiled consumer: it
registers an event type, appends an event and reads it back.

## Configure it

| Setting | Default | Effect |
| --- | --- | --- |
| `WithImage(image)` | `DefaultImage` | Kernel image to run; it must be a `-development` image |
| `WithStartupTimeout(duration)` | 4 minutes | Bounds the whole `Start`, including an image pull |

| Accessor | Value |
| --- | --- |
| `Address()` | Host and mapped port, for example `localhost:55012` |
| `Endpoint()` | `chronicle://` connection string without credentials |
| `Credentials()` | Client ID and secret built into development kernels |
| `TLSConfig()` | Policy that trusts only this kernel's certificate |

The container listens on port 35000, but the host port is always one Docker picks.
Never assume 35000 on the host. Chronicle.Go uses the development credentials when the
connection string has none; pass `Credentials()` to a client that needs them explicitly.
The values are public and protect nothing. The fixture does not log them, and it does
not print the kernel's output.

## What ready means

`Start` returns after `GET /health` answers 200 over verified TLS. That means the
kernel process is serving. It does **not** mean that a client has connected or
registered its types, or that an observer has attached or caught up. Wait for those
through your client.

## TLS trust is for development only

A development kernel generates a self-signed certificate when it starts. `Start`
reads the certificate from the mapped port and then checks `/health` with a policy that
trusts exactly that certificate for the name `localhost`. `TLSConfig()` returns the same
policy, so another server's certificate is refused.

This is trust on first use: nothing authenticates the first read, so the fixture relies
on you controlling the Docker host and the path to it. Never use this policy with a
kernel the fixture did not start.

## Shutdown order

`Close` runs the functions passed to `OnClose` in reverse order, then terminates the
container, and returns all errors joined. Register each client right after creating it.
A registered function must return when its context ends.

- Repeated and concurrent `Close` calls share one shutdown and return its result. A
  failed shutdown is not retried.
- The registered functions share a 30-second budget. Terminating the container has its
  own 30 seconds.
- The context passed to `Close` bounds only your wait. If it ends first, shutdown
  continues in the background, so do not exit the process yet.
- After `Close` has begun, `OnClose` returns `ErrClosed` and you still own the client.

If `Start` fails or its context is canceled, it terminates the container with a fresh
30-second budget and joins any cleanup error to the startup error. Cancellation while
Docker is creating the container is delayed by up to 30 seconds, because an
interrupted create request can leave a container that nothing can identify. If the
process is killed, Testcontainers' reaper container (Ryuk) removes what is left, unless
you disable it.

## Run the tests

The tagged tests need a running Docker daemon with the kernel and `testcontainers/ryuk`
images, or access to pull them. They **fail** without Docker; they never skip.

```sh
cd recipes
GOWORK=off go test -tags=integration -count=1 -timeout=8m ./kernelfixture
```

Set `CHRONICLE_KERNELFIXTURE_IMAGE` to run these tests against another kernel image. Only
the tests read it. `go test ./...` without the tag needs no Docker, so the module
matrix can run it on every platform. The `kernel-fixture-recipe` job in the
[kernel integration workflow](../../.github/workflows/integration.yml) runs the tagged
tests on Linux.

## Upgrade the pins

Change the kernel version in these places together, then run the tagged tests:

- `DefaultImage` in [kernel.go](kernel.go)
- every service `image` in the [kernel integration workflow](../../.github/workflows/integration.yml)

Search the repository for the old tag as well, because documentation and other tests name it.

[go.mod](../go.mod) pins Testcontainers `v0.45.0` and Chronicle.Go `v0.48.1`. Choose a
Chronicle.Go release whose own integration workflow ran against the pinned kernel.
Review the cancellation tests when you upgrade Testcontainers: they cover how it behaves
when startup is interrupted.
