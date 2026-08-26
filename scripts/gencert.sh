#!/bin/sh
# Generates a self-signed certificate for local development.
#
# WebTransport's serverCertificateHashes API only accepts ECDSA P-256 certificates
# valid for less than 14 days, so those constraints are baked in here.
set -eu

out="${1:-certs}"
mkdir -p "$out"

openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes \
	-keyout "$out/key.pem" -out "$out/cert.pem" \
	-days 13 -subj "/CN=localhost" \
	-addext "subjectAltName=DNS:localhost,IP:127.0.0.1"

echo "wrote $out/cert.pem and $out/key.pem"
