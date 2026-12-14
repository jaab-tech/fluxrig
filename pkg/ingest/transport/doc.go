// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

// Package transport holds the clients that move telemetry and audit seals to
// a store outside the Mixer: an S3-compatible bucket, a NATS object store, and
// an OpenTelemetry collector over OTLP/HTTP.
//
// It must not import the DuckDB store. The Rack binary links it through the
// audit trail commands, and the Rack builds with CGO_ENABLED=0 only while
// nothing it links needs cgo.
package transport
