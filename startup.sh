#!/bin/sh
# Brings up the WebTransport server and the React client together.
#
# Generates a dev certificate if there isn't a usable one, hands its hash to the
# client via client/.env.local, then runs both processes until you Ctrl-C.
set -eu

cd "$(dirname "$0")"

# Bind on every interface. Binding "localhost" resolves to a single family, and
# on macOS that is IPv4, while browsers resolve localhost to ::1 first -- the
# connection then never reaches the server.
SERVER_ADDR="${SERVER_ADDR:-:4433}"
# The host the browser dials, which needs a real hostname unlike the bind address.
CLIENT_HOST="${CLIENT_HOST:-localhost:4433}"
# One .sqlog per connection, for https://qvis.quictools.info. Unset to disable.
QLOGDIR="${QLOGDIR:-qlog}"
export QLOGDIR

# A hash-pinned certificate is short-lived by design, so regenerate once it is
# within a day of expiring.
if [ ! -f certs/cert.pem ] || ! openssl x509 -in certs/cert.pem -checkend 86400 -noout >/dev/null 2>&1; then
	echo "==> generating development certificate"
	./scripts/gencert.sh >/dev/null
fi

# Same value the server logs; computed here so the client never has to wait for
# the server to come up.
hash=$(openssl x509 -in certs/cert.pem -outform der | openssl dgst -sha256 -binary | base64)
echo "==> certificate hash: $hash"

printf 'VITE_WT_URL=https://%s/\nVITE_WT_CERT_HASH=%s\n' "$CLIENT_HOST" "$hash" > client/.env.local

if [ ! -d client/node_modules ]; then
	echo "==> installing client dependencies"
	(cd client && bun install)
fi

# Build rather than `go run`, so the trap below kills the server itself and not
# a parent that leaves it orphaned.
echo "==> building server"
go build -o .bin/server .

# Job control puts each background job in its own process group, so cleanup can
# signal the whole tree at once. `bun dev` spawns vite as a child process, which
# a plain `kill $!` would leave orphaned and still holding port 5173.
set -m

pids=""
cleanup() {
	trap - INT TERM EXIT
	for pid in $pids; do
		kill -TERM "-$pid" 2>/dev/null || true
	done
	wait 2>/dev/null || true
}
trap cleanup INT TERM EXIT

echo "==> server on udp $SERVER_ADDR"
./.bin/server -addr "$SERVER_ADDR" &
pids="$!"

echo "==> client on http://localhost:5173"
(cd client && exec bun dev) &
pids="$pids $!"

wait || true
