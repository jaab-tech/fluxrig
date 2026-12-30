// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package ingest

import "github.com/jaab-tech/fluxrig/pkg/ingest/transport"

// The remote stores and the OTLP client live in package transport, which does
// not link DuckDB. These names keep the Mixer and this package on the same
// types.
type (
	Remote       = transport.Remote
	RemoteObject = transport.RemoteObject
	S3Remote     = transport.S3Remote
	S3Options    = transport.S3Options
	NATSRemote   = transport.NATSRemote
)

var (
	NewS3Remote   = transport.NewS3Remote
	NewNATSRemote = transport.NewNATSRemote
	OTLPClient    = transport.OTLPClient
)
