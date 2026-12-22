#!/usr/bin/env bash
# Copyright (c) Cratis. All rights reserved.
# Licensed under the MIT license. See LICENSE file in the project root for full license information.

# Only for a fresh, disposable 19.32.3-development test container. Never use on
# an existing store: losing this ephemeral certificate loses encrypted data.
#
# Since Chronicle 19.147.0 every PII erasure waits Compliance:Encryption:RevocationGrace
# (default 00:00:05) before it is confirmed. The suite erases many times, so the
# default alone can exhaust the go test timeout; tests use a 1 second grace.
set -euo pipefail
container=${1:?Pass the disposable integration container name or ID}

docker exec "$container" sh -ec '
    test ! -e /app/appsettings.Production.json
    test -z "$DOTNET_ENVIRONMENT"
    test -z "$ASPNETCORE_ENVIRONMENT"
    umask 077
    openssl req -x509 -newkey rsa:2048 -nodes -days 1 \
        -subj /CN=chronicle-go-disposable-test \
        -keyout /tmp/compliance-test.key -out /tmp/compliance-test.crt >/dev/null 2>&1
    openssl pkcs12 -export -out /tmp/compliance-test.pfx \
        -inkey /tmp/compliance-test.key -in /tmp/compliance-test.crt -passout pass:
    printf "%s\n" '\''{"Cratis":{"Chronicle":{"EncryptionCertificate":{"CertificatePath":"/tmp/compliance-test.pfx","CertificatePassword":""},"Compliance":{"Encryption":{"RevocationGrace":"00:00:01"}}}}}'\'' > /app/appsettings.Production.json
'

# Restart only a kernel that finished starting. A SQLite kernel stopped before its
# first migration completes can hang at every later start.
port=$(docker port "$container" 35000/tcp | head -n 1)
port=${port##*:}
for ((attempt = 1; ; attempt++)); do
    curl -skf --noproxy '*' --max-time 3 "https://localhost:${port:?Publish container port 35000}/health" >/dev/null && break
    if ((attempt == 90)); then
        echo "The kernel in $container did not become healthy before the restart." >&2
        docker logs --tail 100 "$container" >&2
        exit 1
    fi
    sleep 2
done
docker restart "$container"
