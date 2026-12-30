// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

/*
Package record defines the Mixer-owned audit trail.

Producers write raw JSON records to record.stream. The Mixer reads that
stream and writes signed seals to record.seal_stream. The lease holder is the
only sealer when the Mixer cluster uses a write lease. A single Mixer without
the lease is the only writer by configuration.

Each seal contains its entries, the covered stream sequence range, missing
ranges, an entry digest, the previous seal hash and an Ed25519 signature. A
verifier checks the full chain against record.trusted_signers_file. The seal
stream denies delete and purge through the JetStream API. The chain detects
changes to retained seals. An external sink keeps a second copy.

Reads of the trail are recorded too. Each query, export and verification writes
an "access" event with its actor, filter and result, and refuses to run when
the attempt cannot be written.

# CCC Logging catalog v2026.11

The map below covers the controls of the FINOS Common Cloud Controls Logging
catalog (CCC.Logging) and the Core controls it imports that concern the trail.
A control is met only where the code enforces it. Operator obligations are
named as such.

  - CCC.Logging.CN01 Centralized Log Aggregation, partial. Control-plane events
    and producer records share one raw stream. Rack and cloud provider logs
    reach the Mixer only through their own producers.
  - CCC.Logging.CN02 Retention, partial. record.max_age bounds the raw records
    before they are sealed, and it defaults to 2160h. Seals carry no age limit,
    so a query does not return an empty result for an old entry. Setting the
    retention for the trail is an operator decision.
  - CCC.Logging.CN03 Object lock, operator. The sink writes to S3 or NATS
    Object Store. Enabling object lock on that bucket is configuration outside
    the Mixer. The local DuckDB copy has no WORM protection.
  - CCC.Logging.CN04 Restrict field access, not met. The trail has no field
    masking, and the API authenticates with one token, so it has no per-user
    field restriction.
  - CCC.Logging.CN05 Bucket not public, operator. The Mixer does not check
    the bucket's access policy.
  - CCC.Logging.CN06 Exfiltration alert, partial. Queries and exports are
    counted (flux.mixer.record.query_attempts, export_attempts), and each read
    is an access event. No alert rule runs in the Mixer.
  - CCC.Logging.CN07 Tamper alert, partial. A repair of the record streams is
    logged by the Mixer. No alert is raised.
  - CCC.Logging.CN08 Sink in the trust perimeter, met for object stores. A
    remote S3 or OTLP sink starts only when its host is in record.sink_hosts.
    The list is per environment. A local, DuckDB or NATS sink runs inside the
    Mixer's perimeter and needs no entry.
  - CCC.Logging.CN09 Ingestion failure alert, partial. Sink and raw publish
    failures are counted (flux.mixer.record.sink_failures and
    raw_publish_failures). No alert is raised, and a silent gap in the stream
    is listed as missing in the next seal.
  - CCC.Logging.CN10 Entry boundaries, met for sealing. A raw record that is
    not one JSON object is left out of the seal and its sequence is stated as
    missing. The count is flux.mixer.record.rejected_entries. The write
    endpoint accepts only one JSON object.
  - CCC.Core.CN04 Log all access and changes, partial. Control-plane changes
    (scenario import and activation, Rack actions and enrollment, spec import,
    Wasm import and trust), reads of the trail, and writes to it are recorded.
    An action that cannot be recorded is refused. Reads of other data are not
    recorded.
  - CCC.Core.CN09 Integrity of access logs, met for object stores. Seals are
    signed and chained, so an altered entry fails verification. Verification
    also reads the newest seal of the object sink and compares it with the
    trail: a trail cut below that seal, a seal with another hash, or an empty
    trail beside a sink that holds seals answers 409. The sealer makes the
    same check before its first seal and seals nothing while it fails, and an
    object sink never replaces another seal under its key, so a Mixer that
    lost its trail cannot write a second chain over the copy. The check needs
    an object sink (S3 or NATS). An OTLP sink cannot be read back, and a local
    copy sits on the same host as the trail.
  - CCC.Core.CN11 Protect encryption keys, operator. The private signing key is
    a file the operator mounts. The Mixer does not check its permissions.
  - CCC.Core.CN16 Alert on protective configuration changes, not met.

The CCC catalog does not set a retention duration. The 2160h default is the
fluxrig policy. The operator must set it to meet the deployment's legal and
operational requirements. NATS replicas do not replace a backup.

# Signing-key rotation

 1. Run fluxrig record keygen to write a private key and its public key.
 2. Append the new public-key line to record.trusted_signers_file on every
    Mixer. Keep all old public keys in this file.
 3. Restart Mixers one at a time while they still use the old private key. This
    loads the expanded trust file on every Mixer.
 4. Set record.signing_key_file to the new private key on every Mixer.
 5. Restart Mixers one at a time. The lease holder signs new seals with the new
    key. The hash chain continues from the previous seal.
 6. Keep old public keys while the trail contains seals signed by them.
    Removing an old key makes verification of those seals fail.

Every Mixer needs the same trust file and a private key whose public key is in
that file. Do not use the cluster key to sign audit seals. That key identifies
the control plane, not the audit issuer. The process does not revoke a signing
key that an attacker compromised. It does not replace a sealed record.

The Mixer exports these counters through its existing telemetry provider:

  - flux.mixer.record.seals and flux.mixer.record.entries
  - flux.mixer.record.seal_failures and flux.mixer.record.sink_failures
  - flux.mixer.record.verify_failures
  - flux.mixer.record.query_attempts, flux.mixer.record.queries and
    flux.mixer.record.query_entries
  - flux.mixer.record.export_attempts, flux.mixer.record.exports and
    flux.mixer.record.raw_publish_failures

Set telemetry.disabled to false to send these counters through the configured
telemetry sink.

The API verifies the full seal chain in sequence before it answers a query or
an export. It keeps only a bounded number of matching entries in memory. A
query scans the chain to verify it, even when its time range is short.
*/
package record
