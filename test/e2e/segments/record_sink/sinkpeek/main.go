// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

// Command sinkpeek prints each object of an audit trail sink with the SHA-256
// of its content, one per line, sorted by key. The record_sink segment takes
// it before and after a lost trail and compares the two.
//
//	sinkpeek s3 <endpoint> <bucket> <prefix>
//	sinkpeek nats <url> <bucket> <prefix>
package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/jaab-tech/fluxrig/pkg/ingest/transport"
)

func main() {
	if len(os.Args) != 5 {
		fmt.Fprintln(os.Stderr, "usage: sinkpeek s3|nats <endpoint-or-url> <bucket> <prefix>")
		os.Exit(2)
	}
	kind, addr, bucket, prefix := os.Args[1], os.Args[2], os.Args[3], os.Args[4]
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var remote transport.Remote
	var err error
	switch kind {
	case "s3":
		remote, err = transport.NewS3Remote(ctx, transport.S3Options{
			Endpoint: addr, Bucket: bucket, Region: "us-east-1", AccessKey: "key", SecretKey: "secret", Plaintext: true,
		})
	case "nats":
		var nc *nats.Conn
		nc, err = nats.Connect(addr)
		if err == nil {
			defer nc.Close()
			var js jetstream.JetStream
			js, err = jetstream.New(nc)
			if err == nil {
				remote, err = transport.NewNATSRemote(ctx, js, bucket, 1)
			}
		}
	default:
		err = fmt.Errorf("unknown sink %q", kind)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "sinkpeek:", err)
		os.Exit(1)
	}
	objs, err := remote.List(ctx, prefix)
	if err != nil {
		fmt.Fprintln(os.Stderr, "sinkpeek: list:", err)
		os.Exit(1)
	}
	keys := make([]string, 0, len(objs))
	for _, o := range objs {
		keys = append(keys, o.Key)
	}
	sort.Strings(keys)
	dir, err := os.MkdirTemp("", "sinkpeek-*")
	if err != nil {
		fmt.Fprintln(os.Stderr, "sinkpeek:", err)
		os.Exit(1)
	}
	defer func() { _ = os.RemoveAll(dir) }()
	for i, k := range keys {
		path := filepath.Join(dir, fmt.Sprint(i))
		if err := remote.Get(ctx, k, path); err != nil {
			fmt.Fprintln(os.Stderr, "sinkpeek: get", k+":", err)
			os.Exit(1)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			fmt.Fprintln(os.Stderr, "sinkpeek:", err)
			os.Exit(1)
		}
		sum := sha256.Sum256(data)
		fmt.Println(k, hex.EncodeToString(sum[:]))
	}
}
