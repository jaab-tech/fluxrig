---
id: changelog
slug: /changelog
title: Changelog
---

# Changelog

[![Keep a Changelog](https://img.shields.io/badge/changelog-Keep%20a%20Changelog%201.0.0-orange.svg)](https://keepachangelog.com/en/1.0.0/)
[![Semantic Versioning](https://img.shields.io/badge/semver-2.0.0-blue.svg)](https://semver.org/)

All notable changes to the **fluxrig** project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## Phase 4: scale & hardening

| Version | Date | Status | Summary |
| :--- | :--- | :--- | :--- |
| [v0.22.0](#v0220) | 2027-01-01 | Delivered | Stored taps survive an outage of the bus and a power cut, and a search of them takes far less memory. Messages and telemetry are no longer handled twice behind a slow one or lost in a short failure, the Mixer spends far less CPU on telemetry, a guaranteed wire can wait between retries, and a Rack can record a share of the traces |
| [v0.21.0](#v0210) | 2026-12-31 | Delivered | The CALM document of a scenario is written for CALM 1.4, with the ports of a gear, the socket of an I/O gear and the bus of the Mixer as interfaces, and an ISO 8583 socket names the exact spec of its messages. The controls of the audit trail are in the document and can be evaluated. `io_iso8583` reads an ASCII length prefix and sets TCP keep-alive |
| [v0.20.3](#v0203) | 2026-12-30 | Delivered | The reference spec v3.1.2 is back to the bytes it was released with |
| [v0.20.2](#v0202) | 2026-12-29 | Delivered | Four examples that changed under their old version get a new one, and a test refuses an example that changes without a new version |
| [v0.20.1](#v0201) | 2026-12-23 | Delivered | The changelog gives every release its summary, and fluxrig-ent v0.4.1 ships with it |
| [v0.20.0](#v0200) | 2026-12-23 | Delivered | An ISO 8583 frame can be read with a spec outside any scenario, a part's value set and the first rule that holds are enforced, EMV data in DE 55 reads as BER-TLV with the reference spec v3.1.2, and a read session cannot fill the audit trail |
| [v0.19.1](#v0191) | 2026-12-22 | Delivered | The refusals of a read session's request limit are logged, a read session gets 404 outside the API, and a tap to a Rack that is not connected logs at debug |
| [v0.19.0](#v0190) | 2026-12-21 | Delivered | The API behind fluxrig Studio: taps on the ports of a Rack with stored records, gear pause, resume, restart and message injection, retired versions, and a reference for every stored spec |
| [v0.18.0](#v0180) | 2026-12-14 | Delivered | Scenario versions in the content store, browser sessions on the API, wires that keep their place across a reload, Go 1.27.5 and Bento v1.23.0, and a static Rack again |
| [v0.17.1](#v0171) | 2026-12-08 | Delivered | A Mixer that lost its trail no longer writes over the copy in its sink, and nats-server 2.15.3 fixes a queue subscription weight amplification and two races |
| [v0.17.0](#v0170) | 2026-12-07 | Delivered | A sealed audit trail, the observer gear and run reports (experimental), Conductor metrics, and binary fields in a fluxMsg as bytes (breaking) |
| [v0.16.0](#v0160) | 2026-11-23 | Delivered | A Coat Check daemon no longer loses a timeout to the bucket's expiry and takes up what was parked before it started, `delete_on_restore` can make a parked entry single use, the moov modules move, and Go 1.26.11 fixes GO-2026-6859 |
| [v0.15.1](#v0151) | 2026-11-21 | Delivered | A Rack that enrolls again gets the active scenario from the Mixer, which v0.15.0 dropped, and `enrollment.push_timeout` bounds that push |
| [v0.15.0](#v0150) | 2026-11-21 | Delivered | Several Mixers share one control plane on an operator-run NATS cluster, with a write lease, shared telemetry and per-Rack permissions. Faster failover detection, batched event and log shipping, and a hardened API and Wasm surface |
| [v0.14.0](#v0140) | 2026-11-01 | Delivered | A server can greet a client that sent nothing, through durable connection events, a misspelt gear option is refused, a late reply can reach the new connection of its peer, and the Wasm gear refuses an unsigned catalog module and applies its memory limit |
| [v0.13.1](#v0131) | 2026-10-25 | Delivered | Go 1.26.10 and x/net v0.60.0 close 23 reachable vulnerabilities, an approved Rack gets the active scenario, `fluxrig check` reports a bad configuration and answers in seconds, dead letter publishes and file wire sources are bounded, and a server reply carries the swapped TPDU |
| [v0.13.0](#v0130) | 2026-10-20 | Delivered | ISO 20022 support: an ISO 8583 network bridges to the RTP rail, specs and lookup data upload to the Mixer, the registry lives on the bus, and a Rack parks messages while the bus is down |
| [v0.12.0](#v0120) | 2026-09-28 | Delivered | The Mixer's API and a Rack's enrollment and heartbeat now require authentication, a Rack pins the Mixer's signing key, and guaranteed-lane messages ack only once handled |
| [v0.11.0](#v0110) | 2026-09-24 | Delivered | The message store is encrypted at rest, wires choose a lane (hot or guaranteed), and the first licensed enterprise gears ship alongside the core release |
| [v0.10.0](#v0100) | 2026-09-07 | Delivered | The semantic layer stops being documentation: a spec's rules are enforced on traffic |
| [v0.9.0](#v090) | 2026-09-03 | Delivered | Enrichment from outside the message, and correlation keys that survive a bus hop |
| [v0.8.0](#v080) | 2026-08-24 | Delivered | EMV chip data: BER-TLV parsing with unknown-tag preservation |
| [v0.7.1](#v071) | 2026-08-10 | Delivered | ISO 8583 TLV length hardening |
| [v0.7.0](#v070) | 2026-08-01 | Delivered | Payment switch: Conductor gear, gear manifests, ISO 8583 TLS |


## [v0.22.0] - 2027-01-01 {#v0220}

### Added

- **A wire can wait between retries.** When a gear fails on a message of a
  guaranteed wire, its five deliveries come one right after the other, and a
  failure of a second sends the message to the dead letter stream.
  `retry_wait: "1s"` on the wire puts 1, 2, 4 and 8 seconds between them.
  Without the field nothing changes. Use it for flows that can arrive late,
  such as advices, and not for an authorization that a terminal waits for.
- **A setting for the share of traces a Rack records.**
  `telemetry.trace_sample_ratio` takes a number from 0 to 1. The default is
  1, every trace, as before. A trace holds several spans for each message, so
  at high volume the spans are most of the telemetry, and a lower share is
  what reduces it. The Rack where a trace starts decides for all of it.
  Metrics still count every message.
- **A Rack says when spans did not get to the bus.** While the bus is away or
  slow, the spans that do not fit in a queue of 2,048 were dropped without a
  word. A warning a minute now says at least how many,
  and `flux.telemetry.spans_unsent` counts them.

### Changed

- **A Rack uses about 15% less CPU for ISO 8583 traffic**, measured with two
  Racks at 500 messages a second. A message between two gears of one Rack is
  copied directly, with the same types, where each hop encoded it in CBOR and
  decoded it again. A message with a value of an unusual type still takes that
  path. The codecs look up a field without building its name each time.
- **Storing the spans and tap records of a busy Rack takes less CPU.** The
  spans of up to half a second are stored in one commit instead of one for
  each telemetry message, and are read without copies: 55% less CPU for the
  same spans. A telemetry message is acknowledged only after its spans are
  stored. Tap records are written in bulk.
- **Stored taps are searched faster, and a search no longer holds up the
  writes.** Each batch added a file for each port, every 5 seconds, and a
  search opened them all: 0.7 s for the last 6 hours of one tap in a test, now
  12 ms. The Mixer joins the small files. Searches run at the same time, and a
  write does not wait for them. An earlier version does not see joined files.
- **A search of the stored taps takes far less memory.** It sorted the whole
  records to return one page of them. In a test with 1.7 million stored
  records and four searches at a time, the Mixer went up to 4.7 GiB, and with
  1 GiB of memory more than half of them failed. It now stays below 0.8 GiB and
  they all answer.
- **The log says when stored taps go before the end of their keep.** Over
  `tap.store.max_rows`, one million records for each Rack by default, the
  Mixer removes the oldest records of the Rack. It said so at debug level
  only. It now warns once an hour for each Rack.

### Fixed

- **A slow message no longer multiplies the ones behind it.** The ack wait of
  a message (`snake.ack_wait`, 10 seconds) also runs while it waits behind a
  slow one, so the bus sent it again, and a gear or the telemetry store
  handled every copy. After one long stall the same messages were handled up
  to four times in a test. A subscription now acknowledges and skips a
  message it has settled.
- **A message a gear holds for long is not delivered again meanwhile.** A
  gear that acknowledges later, such as a Bento pipeline that waits to fill a
  batch, got a copy of the message after each `snake.ack_wait`, up to five in
  all. The bus now keeps the message with the gear for as long as the gear
  works on it. If the Rack dies, the message comes again after the ack wait.
- **A subscription reads a stream that was created again.** A repair of the
  bus store can delete a stream and create it again, and its messages count
  from 1. A Rack that was up through it kept its old place and skipped every
  message until the stream got there.
- **Stored tap records survive a failed write.** When a batch of tap records
  could not be written, the confirmation of the next batch confirmed it too,
  and its records were lost. The Mixer now goes back to the failed batch.
- **Stored taps keep up above 200 records a second.** The Mixer took at most
  1,000 records in each `tap.store.batch_interval`, 5 seconds by default. At a
  higher rate the stored records fell behind for as long as it lasted, and
  the stream could drop the oldest before they were stored. The shared
  telemetry store had the same limit, 1,000 messages in each batch.
- **Stored taps keep the records of a bus outage.** A Rack sent the records to
  store without a confirmation, so what did not fit in the buffer of the NATS
  client was lost without a word: in a test, one record in six over an outage
  of 45 seconds. A Rack now holds up to 32 MiB of them and sends each one until
  the stream has it. A warning a minute, at most, and
  `flux.tap.records_lost` say how many it could not keep. A Rack that stops
  also stores the records of its last messages.
- **A message of up to `max_payload_size` crosses the bus.** The default is
  2 MiB, and the bus of the Mixer took 1 MiB: a message in between was
  accepted from its gear and then dropped, with only a line in the log. The
  bus now takes what `mixer.max_payload_size` allows. An external NATS keeps
  its own `max_payload`.
- **A gear hears that the bus can never take its message.** The Rack
  reported success and dropped the message later. It now gives the gear the
  error, unless a gear of the same Rack already has the message, and counts
  it in the errors of the gear.
- **`max_payload_size` also counts what is inside maps and lists,** and text
  that is not UTF-8 is refused where it is sent. The next gear could not
  decode it, and the message was lost there. Send such data as bytes.
- **A power cut does not lose stored taps or telemetry that was confirmed.**
  The Mixer confirmed a batch, or deleted its rows from the database, when
  its files were written but maybe not on the disk yet. It now forces them to
  the disk first. The bus itself still forces its data to the disk every 2
  minutes, so a power cut can lose the newest messages. A crash of the
  process loses neither.
- **A stored tap has the first messages too.** The taps of a scenario opened
  after its gears started, and missed what a source sent in between.
- **An old activation does not come back.** A push of a scenario that a Rack
  had not confirmed could be delivered after a newer one, and the Rack went
  back to the earlier scenario.
- **Two activations in the same second restart the gears twice.** The Rack
  took the second for a copy of the first. It also knows the activation of
  the scenario it resumed from its local copy.
- **Telemetry survives a short failure of its store.** A message the Mixer
  could not store came back at once, and its five deliveries were over within
  milliseconds. They are now 1, 2, 4 and 8 seconds apart.
- **A message waits for the dead letter stream.** When a gear failed on the
  last delivery and the dead letter could not be written either, the message
  was lost. The bus now writes the dead letter again until it succeeds or the
  message leaves its stream. The gear still sees a message five times at most.
- **The log says what happened to a replaced consumer.** The bus deletes a
  consumer whose client is busy with one message for longer than
  `snake.inactive_threshold`. The warning said it was lost with its server.
- **`snake.stream_max_bytes` and `snake.stream_max_age` apply to the message
  stream and to the telemetry stream.** At every start the Mixer set both
  streams to 24 hours and no size limit, whatever the configuration said, so
  the bus store could fill the disk: about 5.5 KB for each message of a
  scenario of nine gears with every trace recorded. With the default, each
  stream now keeps the newest 1 GiB. Raise the setting if a consumer needs
  older messages.
- **A Mixer that stores tap records no longer grows for as long as it runs.**
  Each batch stayed in memory after it was written, about 0.3 KB for each
  record.
- **A Mixer that starts no longer logs an error for a Rack that is already
  registered.** The bus gave it the last Hello it held, and it reported a name
  conflict.
- **An activation starts the gears of a Rack once.** A Rack that enrolled at
  the moment the Mixer activated a scenario received that activation twice and
  could restart its gears some milliseconds after their start. That closed the
  connections of its I/O gears, and what the peer sent until it connected
  again was lost.
- **The Mixer spends far less CPU on telemetry.** It stored each log line,
  metric and span in a transaction of its own, about 5 ms of CPU a row, so
  60 rows a second kept a quarter of a core busy and a loaded host fell
  behind. The rows of one telemetry message are now stored together. A row
  the store refuses still costs only itself.
- **A stored metric keeps the time it was measured.** The Mixer stored it
  with the time it processed it, so a Mixer that fell behind showed a gap in
  a chart and then a burst of points.
- **A stored metric has its type and unit, and a stored span its kind and
  status.** They were always empty.
- **The OTLP export sends a counter as a sum of deltas.** With no type, each
  counter went out as a gauge. A backend that takes only cumulative sums
  needs a delta to cumulative conversion in its collector.
- **The span of a message a gear could not process has the status error,**
  and the "processing failed" log line names its `flux_id`, which the span
  also carries.
- **A Mixer that starts again stores the telemetry it had not stored yet.**
  With the local store it read only what arrived after its start, so the logs,
  metrics and spans that were in the stream when it stopped were never
  stored. It now goes on from where it stopped. The first start of this
  version still begins with new telemetry.
- **Counts are not lost in a long outage of the bus.** A counter is sent as
  what was counted since the last export. Once the 8 MB buffer of the NATS
  client was full, an export failed and its counts were gone. The exporter
  now keeps up to 20,000 points and sends them, oldest first, when the bus is
  back.
- **A refused record of a telemetry message does not duplicate the others.**
  The stream delivered the whole message again, which stored its good
  records again each time.
- **An export error of the telemetry library says what it is.** It was a log
  line with only "context deadline exceeded". It is now logged once a
  minute while the bus is away, and so is a publish that the full buffer of
  the NATS client refuses. Each Rack wrote hundreds of these lines a minute.
- **A subscription with a backlog of large messages does not drop any.** The
  client asked for 500 messages whatever their size, and dropped what passed
  the 64 MiB it holds. A dropped message came again only after the ack wait.
  One request is now limited to 16 MiB too.

## [v0.21.0] - 2026-12-31 {#v0210}

### Added

- **Interfaces in the CALM document.** `fluxrig scenario calm`,
  `GET /api/v1/topology/calm` and
  `GET /api/v1/scenarios/{name}/{tag}/calm` now describe what joins two
  nodes as interfaces of a node, as CALM 1.4 asks:
  - a gear has one interface of type `port` for each port a wire names,
    with its `name` and its `direction` (`in`, `out` or `inout`);
  - an I/O gear has one interface of type `socket`, with its `role`
    (`server` or `client`), its `protocol` (`TCP`, `TLS` when the gear
    enables TLS, `mTLS` when it also verifies a client certificate) and
    the `host` and `port` it listens on or connects to;
  - the Mixer has one interface of type `bus`, with the protocol `NATS`.

  A `connects` relationship names the interfaces it joins in `source` and
  `destination`. The `metadata.fluxrig` of nodes and relationships does
  not change.

- **The message specification of an ISO 8583 socket in the CALM document.**
  The socket interface names the exact spec that its messages follow, in
  `message-specification`: the `version` that the spec declares, the
  `sha256` of its bytes, and its media type and schema.
  - The spec is the one that the codecs wired to the gear name in
    `spec_path`. When they name different specs, the socket names none.
  - The Mixer reads it from the content store. `fluxrig scenario calm`
    reads it from the file, or from the local store, and reports each one
    that it cannot read.
  - When the address of the spec is known, it is in `url`, and the socket
    also follows the interface definition
    `https://fluxrig.org/schemas/calm/iso8583-tcp.json`, in
    `definition-url` and `config`. The address comes from the new option
    `api.public_url` of the Mixer, or from `--spec-base-url` of the
    command.

  The definition is a proposal to CALM, open for review as issue 75 of
  finos/calm-schema, and it can change.
  `calm validate` loads definitions only from hosts it is told to trust, and
  warns about others: run `calm init-config --allowed-remote-hosts
  fluxrig.org` once to have it check this one.

- **The controls of the audit trail, in CALM.** With `record.enabled`, the
  Mixer node of the CALM document has the 14 controls of the FINOS Common
  Cloud Controls (CCC.Logging and CCC.Core, v2026.11) that concern the
  trail. Each one says what fluxrig does for it, and whether fluxrig or the
  operator is responsible.
- **An evaluation of those controls.** `POST /api/v1/records/controls` and
  `fluxrig record controls` verify the trail and evaluate each control that
  fluxrig is responsible for, as a CALM control evaluation decorator about
  the active scenario. `--out` writes one file for each.
  - The status is `met`, `not-met` or `not-applicable`, as the CALM standard
    has it. A control that is met in part is `not-met`: the findings say what
    is missing, and `passed` says what holds.
  - A control of the operator has no evaluation, because the Mixer cannot
    see how it is met.
  - The trail records each evaluation. A read session cannot ask for one.
- **An ASCII length prefix for ISO 8583.** `io_iso8583` has the option
  `frame_length_encoding`: `binary` (default) or `ascii_decimal`, where a
  message of 123 bytes starts with `0123`. `frame_length_size` is then the
  number of digits, from 1 to 9 (default 4). `iso8583-tool` has
  `-framing-ascii` for its load mode, and refuses a payload that does not
  fit in its length prefix. The CALM document of a scenario names the
  encoding in the framing of the socket. Contributed by
  [Galih Lasahido](https://github.com/galihlasahido).
- **TCP keep-alive in `io_iso8583`.** `tcp_keepalive` (default `true`) and
  `tcp_keepalive_period` (default `15s`) set the probes on the connections
  that a server accepts and on the one that a client dials, with TLS or
  without. The probes do not count as traffic for `idle_timeout`.
  Contributed by [Galih Lasahido](https://github.com/galihlasahido).

### Changed

- **The CALM document is written for CALM 1.4.** Its `$schema` is
  `https://calm.finos.org/release/1.4/meta/calm.json`. CALM 1.4 removed
  `protocol` from relationships, so a socket relationship no longer has
  `"protocol": "TCP"`: read the protocol from the socket interface that
  the relationship names. The tests validate the document against the
  schemas of `@finos/calm-schema` 1.4.0.
- **The trail records the whole result of a verification.** The second
  `record.verify` event now also reports a trail that does not match its
  sink, or a sink that cannot be read. Before, only the chain counted.

## [v0.20.3] - 2026-12-30 {#v0203}

### Fixed

- **The reference spec v3.1.2 changed after its release.** In v0.20.2
  `examples/specs/iso8583-v87-ascii.yaml` carried tidied comments and kept
  version 3.1.2. A store that held the 3.1.2 of v0.20.0 or v0.20.1 refused
  the new bytes with 409, and a bootstrap that loads the examples stopped
  there. The file is back to the bytes of v0.20.0 and v0.20.1. A store
  that first loaded the examples of v0.20.2 holds the other 3.1.2 and
  refuses this one: retiring the spec does not free the tag, so such a
  store keeps the 3.1.2 it has.

## [v0.20.2] - 2026-12-29 {#v0202}

### Added

- **A changed example needs a new version.** `examples/versions.lock`
  records the version and the hash of each example spec, scenario and
  lookup, and a test fails when an example changes and its version does
  not. A store refuses other bytes under a version it already holds, so
  such an example stopped every deploy that loads the examples into a
  store that already had them.

### Fixed

- **Four examples changed under their old version.** In v0.20.0 the
  translation spec `billpay-rtp` and the scenario `billpay_rtp` moved to
  the reference spec v3.1.2 and kept version 1.0.0. In v0.19.0,
  `roaming_enrichment` and `payment_switch_two_regions` changed and kept
  1.0.0 too. A store that held the earlier 1.0.0 refused the new bytes
  with 409. All four are now 1.0.1, and the scenario `billpay_rtp` names
  `billpay-rtp:v1.0.1`.

## [v0.20.1] - 2026-12-23 {#v0201}

### Changed

- **Every release in the changelog has its summary.** The table at the top
  of the changelog gave no summary for v0.17.0 to v0.20.0; each row now says
  what its release brought. Nothing in the code changed.
- **Released with fluxrig-ent v0.4.1.** That release adds the names of the
  screens as tooltips on the collapsed rail of fluxrig Studio; see the
  [enterprise changelog](https://fluxrig.org/docs/enterprise/changelog#v041).

## [v0.20.0] - 2026-12-23 {#v0200}

### Added

- **A spec's responder rules are loaded and checked.** The rules under
  `x-fluxrig-simulation.responder.rules` were never read, so the reference
  spec's two cases (over the limit, expired card) did nothing and nothing
  checked them. The load now reads them in order and refuses a rule whose
  condition does not parse or reads an undeclared field, that sets an
  undeclared field or draws from a set, or whose delay is not a duration. The
  protocol reference lists each rule beside the element it sets. A responder
  uses them when its own configuration writes no rules.

- **An ISO 8583 client can wait for its upstream at start.** A scenario starts
  its gears together, so a client can be asked to send before the upstream it
  dials is listening, and each of those sends failed with "client not
  connected". `io_iso8583` gains `start_wait`: a send that arrives before the
  client's first connection waits for it, up to that long after the gear
  starts. After the window, and after the first connection, a send with no
  connection fails at once as before, so an upstream that never comes up, or
  one that drops later, does not hold the messages behind it. The default is
  `0s`, which keeps the current behaviour. A server refuses the setting.
- **An ISO 8583 frame can be read with a spec outside any scenario.**
  `codec.Inspect` reads one frame with a spec as a decoding codec would and
  returns what a tap shows for it, where the MTI, the bitmap and each field sit
  in the frame, how many bytes the spec left unread, and the rules of the spec
  that the message breaks. Sensitive values stay masked unless clear values are
  asked for. A frame the spec cannot read whole is laid out up to the element
  where reading stopped, which the inspection names with its offset and the
  reason, and the rest of the frame is counted as unread. It is the base of a
  decoder in which a person pastes a message. `codec.Compile` reads a spec
  once for many frames: `Spec.Inspect` then reads a frame without parsing the
  spec again, from any number of goroutines.
  `codec.Pack` goes the other way: it builds the frame of a message written as
  JSON, the document a decoded message gives back, and refuses a field name the
  spec does not know.
- **An extension can tell browser sessions apart.** `api.SessionRef` returns
  the reference of the session behind a request, the short hash the audit trail
  names, so an extension can limit how often each session calls a route.
- **An extension can tell what protocol a spec is for.** `api.ArtefactKind`
  returns the kind the spec list shows (`iso8583`, `iso20022`, `translation` or
  `data`), so an extension applies the same rule as the store.

### Fixed

- **A read session cannot fill the audit trail.** A write sent with a read
  session and no `X-Fluxrig-Console` header was refused, and each refusal
  was recorded in the audit trail. Anyone who signed in for a read session
  could fill the trail that way. The refusal of a read session is no longer
  recorded; the refusal of a write session still is.
- **A condition that YAML reads as a tag is refused at load.** An unquoted
  `when: !present(55)` is a YAML tag followed by nothing. It decoded to an
  empty condition without an error, and the rule then applied to every
  message. The load now refuses a `when` or an `assert` that YAML does not
  read as text, gives the line, and shows the quoted form.
- **NOTICE no longer counts the modules of the lean build.** The count was
  stale. The statement that every module of that build is permissive still
  holds for the Rack and the Mixer.
- **A part's closed value set is enforced.** With `validation` on, the codec
  checked the closed value set of an element and never those of its parts, so
  the reference spec's DE 3 accepted any transaction type and any account type.
  A part's closed set is now checked wherever the element's own rule applies. A
  TLV part is read by its tag. A positional part is read where the spec's wire
  section places it, one group at a time for a layout that repeats. The
  violation names the part, as in `DE 3.1`, and withholds the value as every
  violation does. A part the message does not carry, or that a short value
  does not reach, is not checked.
- **The first rule whose condition holds decides an element.** The
  documentation says the first matching entry of a field's `messages` wins,
  and the validator applied every matching entry instead. An element with a
  conditional rule and a default after it was judged by both: a spec that makes
  DE 55 mandatory on a chip read and forbidden otherwise rejected a chip read
  that carried it. The entries after the first match are now skipped.
- **A field with positional parts keeps its own encoding.** A spec that splits a
  field into positional parts without making it a Composite, as the reference
  spec does with DE 3 (processing code) and DE 54 (additional amounts), compiled
  that field with no encoding: Moov reads `enc` only from a field with no
  subfields. The codec filled the gap with ASCII, so a BCD field with parts
  read wrongly, and any other program that packed with the spec as compiled
  failed on it. The field now compiles with the encoding the spec declares, and
  Moov packs and reads it without help. The parts still mark where each value
  sits, and a short processing code is still padded as before.
- **A positional Composite packs each part with its own encoding.** Packing
  assumed BCD, so an ASCII Composite went out as packed digits. A value that
  does not fill the parts exactly is now refused with the reason.
- **A repeating group cannot be declared a Composite.** Moov reads a
  composite's parts once, so a field with `repeat` declared as `type: Composite`
  could not read a second group. The spec is now refused at load, and a repeating
  field keeps its own type.
- **A TLV composite reads BER-TLV.** A part of a `layout: tlv` composite that
  declares no prefix compiled with a fixed ASCII length and the encoding of
  the field around it, so each value went out with no BER length, and EMV data
  from a chip did not read. A TLV part is now bytes behind its BER length
  unless it declares otherwise, and the field's encoding no longer reaches it.
- **The reference spec is `iso8583-v87-ascii:v3.1.2`.** DE 55 declares its
  three EMV tags as bytes behind their BER length: 9F02 (6 bytes), 5F2A
  (2 bytes) and 9F36 (2 bytes). 9F02 and 5F2A are numeric in EMV and packed
  two digits to a byte, so they read as hex: 5F2A `0840` is 840, USD. 5F2A no
  longer names its value from ISO 4217, whose codes have three digits. The
  examples, the tests and the API examples name v3.1.2. v3.1.1 still loads,
  but it declares 9F02 and 5F2A as numbers, which BER-TLV does not carry, so
  its DE 55 does not read chip data with this release or an earlier one: a
  scenario that carries DE 55 should name v3.1.2.
- **The reference spec reads DE 22 as three digits.** DE 22 is the PAN entry
  mode in its first two digits and the PIN entry capability in the third, and
  the codec keeps the width it reads: a request carries "051" or "901". The
  spec gave the whole element two-digit codes, so with `validation` on it
  flagged every real 0100 and 0200, and its rules on the entry mode, which make
  DE 55 mandatory on a chip read and forbidden on a stripe read and DE 52
  mandatory on a manual entry, never applied. v3.1.2 declares the two parts,
  puts the closed entry-mode set on the first, and its rules read
  `field(22.1)`. The telemetry dimension is `22.1`. Its generator writes one
  example of chip data in DE 55, which a generator that applies the rules
  writes on chip reads only.
- **A rule can read a positional part of decoded traffic.** A field with
  positional parts that is not a composite, such as DE 3 or DE 22, holds its
  parts only in its whole value, so `field(22.1)` read nothing on decoded
  traffic and a rule on it never applied. The codec now cuts the part from the
  whole value where the spec places it, for `when` conditions and `checks`.
- **A generator choice can list whole values.** `choose:` followed by entries
  of `value`, `weight` and `note` draws one value, a literal or a macro, by
  weight; an entry with no weight counts as 1. The reference spec wrote its
  0100 card numbers this way, and the loader did not read the list, so no
  generator could draw from it. The reference spec now also writes DE 3 and
  DE 22 as whole values: a draw from a set that names only the first part
  went out padded into the wrong part ("01", a cash withdrawal, as "000001").
  A choice with a negative weight or no value is refused at load, and so is a
  list on a responder, which answers with one value.

## [v0.19.1] - 2026-12-22 {#v0191}

### Added

### Fixed

- **The refusals of `api.read_session_max_requests` are logged.** A read
  session over the cap got 429 and the log said nothing. The Mixer logs the
  first refusal at once, then at most one line a minute with the count since
  the line before. The line names no session.
- **A read session gets 404 for a path outside the API that the Mixer does
  not serve.** It got 403, so the `/favicon.ico` that a browser asks for by
  itself showed as a refusal. Under `/api/`, a reader still gets 403 for any
  route it may not call.
- **A tap request to a Rack that is not connected logs at debug.** After a
  restart of the Mixer, Studio renews its taps before the Racks reconnect,
  and each renewal logged a warning. A connected Rack that does not answer
  in time still logs one.
- **`fluxrig check` no longer names port 8090 in its Mixer API line.** The
  line shows the address it checks.

## [v0.19.0] - 2026-12-21 {#v0190}

### Upgrading

- **The far side of a socket is named by the gear labels `name` and
  `played_by`.** `peer` and `peer_played_by` still work in this release. The
  topology views report a problem for each, and a later release removes them.
- **An external box is no longer drawn in the zone of its gear's Rack.** The
  LikeC4 view placed it there. Now the labels of the gear place it, in every
  view. To keep a box in its region, add that region to the labels of the
  gear.
- **A shared telemetry store can merge its hours, behind a setting.** With
  `observability.storage.compact`, the lease holder merges the files of each
  hour of `s3` or `nats` into one file per kind. Every Mixer of this release
  reads a merged hour correctly, with the setting on or off. A Mixer of an
  earlier release reads the records of a merged hour twice. Turn the setting
  on only after every Mixer runs this release.

### Added

- **`GET /api/v1/registry` lists the registry.** It gives the node records
  (Mixers, Racks, Snakes and the nodes of other kinds, such as the Robot
  runners) with their presence, the active-scenario pointer, and the
  entities of the scenarios this Mixer registered: the scenario, its gears,
  their ports and the wires, each with its entity ID. It carries no secret
  and no configuration. A part that cannot be read is named in `problems`,
  and the other parts are still listed. A read session can call it.
- **`io_iso8583` gives the header it removes in the metadata.** With
  `tpdu_enabled`, `iso8583.tpdu` holds the TPDU in hex, and a 5 byte TPDU
  also gives `iso8583.tpdu.id`, `iso8583.tpdu.destination` and
  `iso8583.tpdu.source`. With `protocol_header_size` and no TPDU,
  `iso8583.protocol_header` holds the protocol header in hex. Neither needs
  `preserve_headers`, which still keeps `iso8583.raw_header` for the reply.

- **A tap counts its viewers.** An open can name its `viewer`, and the
  Rack keeps the part of each viewer with its own expiry. The tap lives as
  long as its longest part, and `viewers` in each tap of an answer counts
  them. `DELETE .../tap?viewer=<name>` ends only that viewer's part, and the
  tap stays open while another viewer holds it. A close without a viewer
  ends every part, as before. The audit trail records a close that ended
  the tap, not one viewer leaving.
- **The stored tap records can be counted by interval.** `GET
  /api/v1/taps/records/histogram` takes the filters of the records query and
  an `interval` (default `1m`), and answers the count of each interval,
  oldest first. A client can draw what is stored before it reads it.
- **An operator can pause, resume and restart a gear.** `POST
  /api/v1/racks/{rack}/gears/{gear}/pause`, `/resume` and `/restart` ask
  the Rack that runs the gear. A paused gear is stopped: the bus wires into
  it stop taking messages, which wait in the stream, and what the wires
  inside the Rack bring waits in the lane. A resume starts a new instance
  with the configuration of the scenario, and what waited reaches it. What a
  gear keeps only in memory does not survive. `GET
  /api/v1/racks/{rack}/gears` lists the gears of a Rack, which are paused,
  by whom, when and why. A Rack answers on `flux.gearctl.<rack>`, which its
  permissions now allow.
- **An operator can inject a message into a gear.** `POST
  /api/v1/racks/{rack}/gears/{gear}/ports/{port}/inject` hands one message,
  with a payload in base64, hex or text, fields and metadata, to an input
  port. It takes the path a wire delivers on, so it crosses the tap and the
  metrics of the port, and it carries `flux.injected` and
  `flux.injected_by`. The answer comes once the gear has processed it, with
  the gear's error when it refuses the message.
- Each gear action and each injection is recorded in the audit trail before
  it is sent, as `rack.gear.pause`, `rack.gear.resume`, `rack.gear.restart`
  and `rack.gear.inject`, and its outcome after. An injection records the
  size and the SHA-256 of the payload, not its bytes.
- **A version of a scenario or a spec can be retired.** `POST
  /api/v1/scenarios/{name}/{tag}/retire` and `POST
  /api/v1/specs/{name}/{tag}/retire` mark one version retired, with an
  optional reason. `DELETE` on the same path restores it. The bytes stay in
  the store, and the listings show the version with a `retired` object that
  says when, by whom and why. A retired scenario cannot be activated, and the
  active one cannot be retired. `latest` still resolves to the highest
  version. Both changes go to the audit trail as `scenario.retire`,
  `scenario.restore`, `spec.retire` and `spec.restore`.
- **The lease holder merges the hours of a shared telemetry store.** With
  `observability.storage.compact` on, the holder merges the batch files of
  each settled hour of `s3` or `nats` into one file of each kind. An hour
  settles when it ended more than two hours ago and the telemetry stream
  confirmed all of its batches. The name of a merged file gives the range
  of batches it holds, and no Mixer reads a batch in that range. A merge
  that stops halfway does not make a Mixer read a record twice.
  `observability.storage.compact_interval` (default `10m`) sets how often
  the holder looks. The setting is off by default.
- **One metrics query reads several metrics.** `GET /api/v1/telemetry/metrics`
  takes `name` more than once, and answers the points of each name. With
  more than one name, `limit` applies to each name, so a metric with many
  points does not crowd out one with few. A client that showed several
  metrics sent one request for each.
- **`GET /api/v1/scenarios/{name}/{tag}/calm` draws any stored version.** It
  describes one version of a scenario in the content store as a CALM
  architecture, the same document that `GET /api/v1/topology/calm` gives for
  the active scenario. The version does not need to be active, so a client
  can show the topology of a scenario that nothing runs. A read session can
  call it.

- **An extension counts the live read sessions.** `ExtensionDeps.ReadSessions`
  gives the number of read sessions that are live now, the number that
  `api.max_read_sessions` caps. An extension can report it in its own
  statistics. It carries no subject.
- **`POST /api/v1/specs/validate` checks a spec and stores nothing.** It
  runs the checks of the upload: the YAML, the loader of the kind, the store
  references of a translation, the name and the version, and a version that
  already names other content. It answers `200` with `valid`, the `kind`, the
  `name` and `tag` an upload would file it under, and each finding with the
  line it is about when the finding names one. It takes the `name` and `tag`
  parameters of the upload. As every write, it is closed to a read session.
- **A translation spec has a reference.** `GET /api/v1/specs/{name}/{tag}/doc`
  of a translation spec in the store renders the translation reference, in
  HTML or Markdown. It names the protocol specs the translation connects,
  with a link to the reference of each. For each translation, it gives the
  source and target messages and, for every field written, where its value
  comes from: a field of the source, a constant, a lookup or a generated
  value, with the table or the amount format that transforms it. Every
  field shows where it is on the wire, as a data element in ISO 8583 or an
  element path in ISO 20022. The reference also lists the tables and the
  lookups, with the record count of each lookup.
- **The complete reference marks each private element.** With
  `?scope=complete`, the reference of an ISO 8583 or ISO 20022 spec shows
  the elements that the spec marks `scope: private`, with a `private` mark
  beside the name in each message and in the element's own heading or row.
  The header counts them. The public variant still leaves them out.
- **Every stored spec has a reference.** `GET /api/v1/specs/{name}/{tag}/doc`
  of an ISO 20022 spec renders its protocol reference: each message of the
  catalog with the elements it carries, their aliases, usage and meaning;
  each element with its format, value set, sensitivity and usage by message;
  the value sets; and the checks. The public variant leaves out the elements
  marked `scope: private`. Lookup data renders as a table of its records, by
  key, with a column for each field. HTML or Markdown, like the other
  references.
- **The spec listing names the kind of each version.** `GET /api/v1/specs`
  and `GET /api/v1/specs/{name}` give each version a `kind`: `iso8583`,
  `iso20022`, `translation` or `data` (lookup records), read from the stored
  document as the upload reads it. A spec that declares no `protocol` gets
  the one its kind names, so `iso8583-v87-ascii` lists as `iso8583`.
- **A tap record names the scenario that ran.** The field `scenario_urn`
  names the scenario the Rack ran when it saw the message, as the content
  store names it: `name:version`, such as `showcase:v2.3.1`. The Rack sets
  it before the first gear of a scenario starts, so no message of a new
  scenario carries the name of the earlier one. The kept copy carries it
  too, so a stored record leads to the scenario and, with `spec_id`,
  `spec_version` and `spec_hash`, to the spec that decoded it.
- **The diagram joins a socket that crosses Racks.** A client whose
  `connect` names the Rack of a server gear, such as `rack-issuer:18583`, is
  drawn as one socket to the server that binds every interface on that port
  on that Rack. Before, each end got its own external box.
- **A source or a sink can name its far side.** The labels `name` and
  `played_by` on a gear that is not an I/O gear draw a box for what it reads
  or writes, such as a public API. The line runs from the gear to the box, as
  a socket runs from its client to its server: the gear opens the
  connection, whether it reads or writes. Its label says which: `read by` for
  a source, `written by` for a sink. In CALM, the relationship has the kind
  `far_side` and no protocol. A gear with wires both in and out gets no box, and the diagram
  reports a problem.
- **A Rack can copy the messages that cross one port while somebody looks.**
  A tap is opened on `flux.tapctl.<rack>` for one port of one gear, with a
  time to live that the Rack caps at `rack.tap.max_ttl`. Any port of the
  running scenario can be tapped. While the tap lives, the Rack publishes a
  record for each message that crosses the port on
  `flux.tap.<rack>.<gear>.<port>`, on core NATS, with no stream. Every
  record carries the identity of the message: its ID, the message it refers
  to, the trace, the source gear, the flags, the time it was made and its
  path. A gear that knows the spec of its messages, in this release
  `codec_iso8583`, adds the fields. It masks every value its spec marks
  sensitive, and leaves out the raw frame of a message that carries one. Any
  other gear gives the metadata of the message, and its payload and raw frame
  only when the tap is clear: a masked record says `payload_withheld`. Every
  record also carries the whole fluxMSG as the bus encodes it, in CBOR
  diagnostic notation (`envelope`), and a clear record its CBOR bytes in hex
  (`envelope_hex`). A masked envelope leaves out the data and the raw payload,
  and says `envelope_masked`. The hops of the path on the tapping Rack name
  their gear and port. A tap
  can ask for clear values, and the Rack sends them only when
  `rack.tap.allow_clear` is on. A reply carries the
  request it pairs with and the round trip, by the spec's `correlate_on`
  and `pairs_with`, when both sides are tapped on the same Rack. Each
  request waits on its own, so requests that share a key pair with their
  replies one for one, oldest first. A reply whose `RefFluxID` names a
  request that is waiting pairs with that request.
  `rack.tap.max_rate`, `rack.tap.max_record_bytes`, `rack.tap.pair_ttl` and
  `rack.tap.max_pending` bound the cost. `fluxrig scenario permissions`
  gives each Rack its own tap subjects only.
- **A tap can ask for its records to be kept.** A tap request with `keep_ms`
  makes the Rack publish a second copy of each record on
  `flux.tapkeep.<rack>.<gear>.<port>`, with the keep in the record. The copy is
  masked unless the request says the Mixer stores clear values
  (`keep_clear`). For a clear tap, the gear builds a masked copy, and both
  copies carry the same pair and round trip. A change of keep on renewal
  counts as an opening. A request without `keep_set` leaves the keep of a
  live tap as it is, so a viewer that renews a tap does not stop the keep
  that another one asked for. In the same way, a request without
  `clear_set` leaves a live tap clear or masked, and a new tap is masked.
  The open and the list of taps report the keep.
- **The Mixer API opens, renews, lists and closes taps.**
  `POST /api/v1/racks/{rack}/gears/{gear}/ports/{port}/tap` opens a tap, or renews one
  that is open, with an optional `ttl` (default `api.tap_ttl`, `2m`) and
  `clear`. `DELETE` on the same path closes it, and
  `GET /api/v1/racks/{rack}/taps` lists the open taps. The Rack is named by
  its name or its machine ID. A Rack that does not answer within
  `api.tap_timeout` (default `2s`) gives `504`. An unknown gear or port
  gives `404` (`unknown_gear`, `unknown_port`), and a clear tap on a Rack
  that does not allow it `403`, each with the Rack's code and reason. The
  audit trail records `rack.tap.open`, with the port and whether the tap is
  clear, and `rack.tap.close`. A renewal is not recorded.
- **The Mixer stores the records of a tap that asks for it.** A tap opened
  through the API with `keep`, a duration such as `2h`, asks the Rack for a
  kept copy of each record. The Mixer caps the keep at `tap.store.max_keep`
  (default `24h`). A renewal without `keep` leaves the keep as it is, and
  `"0s"` stops it. A renewal without `clear` leaves the tap clear or masked. A keep while `tap.store.enabled` is off gives `403` with
  the code `keep_not_allowed`, and a keep that is not a duration gives `400`.
  The kept copies are masked unless `tap.store.keep_clear` is on. The audit
  trail records the keep and whether the kept copies are clear. The Mixer
  provisions the stream `tap.store.stream` (default `flux-tap-records`) on
  `flux.tapkeep.>`, with a max age of the max keep and a size of
  `tap.store.max_bytes` (default 1 GiB). The Mixer that holds the write lease
  reads the stream and writes the records every `tap.store.batch_interval`
  (default `5s`) as Parquet files under `<store.dir>/taps`, one directory for
  each Rack, gear, port and hour. It confirms a batch to the stream only once its
  files are written, so a Mixer that stops loses no records: the next holder
  writes the batch again and its files replace the old ones. Every
  `tap.store.sweep_interval` (default `1m`), it removes the files whose
  records all expired, then the oldest files of a Rack over
  `tap.store.max_rows` (default 1000000). The telemetry retention does not
  touch the stored records.
- **The API reads, counts and removes the stored tap records.**
  `GET /api/v1/taps/records` returns the records that have not expired, as
  the Rack published them, newest first. It filters by `rack`, `gear`,
  `port`, `from`, `to`, `message_id`, `request_id`, `message` and `direction`, and
  takes `order`, `limit` (at most `tap.store.max_page`, default 1000) and
  `offset`. A read session gets the masked records only. A read that returns
  clear records is recorded in the audit trail as `tap.records.read`.
  `GET /api/v1/taps/storage` gives, by port, the files, their size, and the
  records with the oldest and the newest. `DELETE /api/v1/taps/records`
  removes the records of a Rack, of a gear, of a port, or seen before
  `before`. A gear needs its Rack, and a port its gear. With none of these it needs `all=true`. A file that holds
  records on both sides of `before` is written again with the later ones.
  The Mixer that holds the write lease does the purge: a Mixer without the
  lease forwards it on `flux.tapstore.purge`, and answers `503` with
  `Retry-After` when no Mixer takes it. The audit trail records
  `tap.records.purge` with the filters and the records removed. With
  `tap.store.enabled` off, the three routes answer `501`. The reads use the
  files on the disk of the Mixer that answers.
- **`fluxrig taps storage` and `fluxrig taps purge`** call these routes.
- **A scenario can tap ports.** A gear with `taps: {out: {keep: 24h}}` has
  its `out` port tapped by its Rack from the moment the Rack applies the
  scenario, with no time to live, and the Mixer stores each record for the
  keep. `keep` is required. A gear that declares its ports in
  `config.ports` can be tapped on those ports, and on `in` and `out`.
  `clear: true` stores the records with clear values. It needs
  `rack.tap.allow_clear` on the Rack: without it, the Rack keeps the records
  masked and logs a warning. The Mixer refuses, at import and at activation,
  a scenario with a tap while `tap.store.enabled` is off, a keep longer than
  `tap.store.max_keep`, or `clear` without `tap.store.keep_clear`. A viewer
  that taps the same port joins the tap: it gets live records while it
  watches, the records are kept for the longer of the two keeps, and its
  close or its expiry ends only its own part. With nobody watching, the Rack
  publishes the kept copies only. A scenario that no longer declares the tap
  closes it, unless a viewer has it open. The list of taps reports the
  scenario's keep and clear as `scenario_keep_ms` and `scenario_clear`, and
  omits `expires` while no viewer has the tap.
- **A `503` that a client can retry has `Retry-After`.** When no Mixer holds
  the write lease, or the NATS cluster cannot apply a write yet, the request
  was not applied. The answer now has `Retry-After`, set to one
  `registry.lease_renew` in whole seconds (at least 1). Other `503` answers
  have no `Retry-After`, so a client can retry only the requests that did
  not happen.
- **The Mixers of a bus share the browser sessions.** A session that
  `POST /api/v1/session` starts is kept in the key-value bucket
  `registry.session_bucket` (default `fluxrig_sessions`). Every Mixer on the
  same bus accepts it, a sign-out on one Mixer ends it on all of them, and
  the session outlives a restart of the Mixer. The bucket holds a hash of
  the session id, not the id. While the bucket cannot be read, a Mixer
  accepts the sessions it already checked until they end, and starts no new
  ones. A Mixer that cannot make the bucket at start keeps its sessions in
  memory and logs an error. Set `api.session_ttl` to the same value on every
  Mixer: it is the max age of the bucket.
- **A scenario declares its placement hierarchy.** `meta.placement` lists the
  label keys that nest Racks into containers, the outermost first, for
  example `[region, zone]` or `[site, hall]`. Without it, the one level is
  `region`. A Rack can give a lower level only: the topology views complete
  the path when the other Racks put that value in one place, and report a
  problem when they put it in more than one.
- **The far side of a socket goes into its container.** On an I/O gear whose
  socket leads out of the scenario, the placement keys in its labels put the
  external box into that container. A value that no Rack declares is
  reported, and the box stays outside.
- **`meta.mixer.labels` places the Mixer** with the same keys as a Rack.
  `meta.mixer_region` stays as the short form for the outermost level.
- **Each port and each wire reports its traffic.** A port counts
  `flux.port.messages_in` or `flux.port.messages_out`, under the entity
  `gear.port`. A wire counts `flux.wire.messages_received` and
  `flux.wire.errors` (messages its target gear did not process), under the
  entity `from_gear.port->to_gear.port`. A wire is counted on the Rack that
  delivers its messages, so a wire between two Racks is counted once. The
  Mixer gives an ID to every port that a wire uses, not only to `in` and
  `out`, so a port keeps its entity on every Rack and after a restart.
- **`GET /api/v1/telemetry/logs` filters, orders and pages on the Mixer.**
  `entity` and `level` can repeat: several sources at once, and exact
  severities, where `WARN` also finds `WARNING`. `q` searches the body and the
  attributes, without regard to case. `message_id` finds the lines of one
  message by its `flux_id`, and `trace_id` the lines of one trace. `attr`
  takes `key=value` and can repeat. The key names one attribute as written,
  dots included, and the value matches part of its value, without regard to
  case. `order` is `newest` (the default), `oldest`, `source` or `level`, and
  `offset` skips that many lines of the order, for pages of `limit` lines. A
  filter that cannot be read, such as an `attr` without `=` or a negative
  `offset`, gives `400`.
- **`GET /api/v1/telemetry/logs/stats` counts the logs of a window.** It
  takes the filters of `GET /api/v1/telemetry/logs` and returns the total, the
  count by severity and the count by entity. It reads the whole window, not
  the `limit` lines of a query, so its total gives the number of pages.
- **`GET /api/v1/store/stats` totals the content store.** For specs,
  scenarios and Wasm modules, it gives the number of names, of stored versions
  and their size in bytes. A kind that the Mixer cannot read carries an error,
  and the other kinds are still counted.
- **A browser session has a scope, `read` or `write`.** A session made from the
  API token writes, as before. A read session reaches only the routes that a
  reader may call: the topology, the scenarios and the specs, the Racks, the
  gear catalog, the logs, the metrics and the counts. Every other route
  answers 403 to it, the audit trail and the configuration included, and so
  does a route that the API adds later. `GET /api/v1/session` gives the
  scope. The engine alone has no route that starts a read session: an
  extension starts one (see below).
- **An extension can start a session for a subject it has checked.**
  `ExtensionDeps.StartSession` starts a session with a subject, such as an
  email address, and a scope. The audit trail names the subject as the actor
  of the session. No log line, metric or response carries it. An extension
  route that a read session may call sets `Route.Read`, and a handler reads
  the scope of its caller with `api.SessionScope`.
- **Read sessions can be capped.** `api.max_read_sessions` caps the read
  sessions that live at once, over every Mixer that shares the session
  bucket. A sign-in past it gets 503. `api.read_session_max_requests` caps
  the requests that one read session has open at once, event streams
  included. A request past it gets 429. Both are 0 by default, which sets no
  cap. Sessions of the API token are never capped.
- **The session cookie can be `Secure` behind a proxy.**
  `api.session_cookie_secure = "always"` sets the `Secure` flag on every
  session cookie. Use it when a proxy in front of the Mixer ends TLS and
  reaches the Mixer over plain HTTP: without it the cookie has no `Secure`
  flag there, and a browser can send it over plain HTTP. The default,
  `auto`, sets the flag only when the Mixer itself serves TLS. Any other
  value refuses the start. The cookie that a sign-out clears carries the
  same flag.
- **Sign-in attempts are limited.** `POST /api/v1/session` takes at most
  `api.signin_limit` attempts (60 by default) from all addresses, and
  `api.signin_limit_per_address` (10 by default) from one address, in each
  `api.signin_limit_interval` (1 minute). Every attempt counts, with a right
  token or a wrong one. An attempt past a limit gets 429 with `Retry-After`,
  and its token is not checked. The audit trail records a wrong token as
  before, plus one record when the refusals of a window start and one with
  their count when the window has passed. The counts are in the memory of
  each Mixer. Behind a proxy, set `api.client_address_header` to the header
  that carries the client's address, or every attempt counts against the
  proxy's address. 0 turns a limit off. A tool that signs in often from one
  address, such as a load test, needs a higher per-address limit or 0.
- **The audit trail tells browser sessions apart.** A record of a request
  made in a browser session has the attributes `auth` (`session`) and
  `session`, a short reference to the session that cannot be turned back
  into its ID. Two people who sign in with the API token are both the actor
  `api`, and their records now carry different references. A request with
  the bearer token has neither attribute.
- **A node can enroll with a kind.** The Hello carries an optional `kind`.
  Empty is a Rack, and `robot-runner` is a node that runs test suites. The
  Mixer refuses a Hello with any other kind and writes nothing. The first
  enrollment sets the kind, and a later Hello cannot change it. A node of
  another kind gets no scenario: not on enrollment, and not from a deploy
  that names it. `GET /api/v1/racks` returns `kind`, and `?kind=` lists one
  kind only (`?kind=` with no value lists the Racks). The audit trail
  records the kind with the enrollment.
- **`rack.kind` sets the kind a node enrolls with.** A node starts only when
  its binary has code for the kind. That code runs while the enrollment is
  active, on the node's bus connection, and stops with the session. The
  open-source Rack has no code for `robot-runner`, so it refuses that kind.

### Changed

- **Built with `nats-server` v2.15.4.** It fixes JetStream recovery of a
  file store and of consumer state, and checks a subscription against its
  permission as a filter: a grant that ends in `*` no longer allows a
  subscription to `>`. The grants fluxrig writes are exact subjects or end in
  `>`, so none of them changes.

- **The Mixer merges the telemetry files of each closed hour into one.**
  A flush writes a file of logs, of metrics and of spans every few seconds,
  so an hour held hundreds of files, and a query opened every file of its
  window. A few minutes after an hour ends, the Mixer that keeps its
  telemetry on its own disk merges the files of that hour into one, with
  every record. A query never sees the files of an hour twice or not at
  all. The merged file is named by the time of the newest file it replaces,
  so retention keeps the hour as long as before. With a shared telemetry
  store the files stay as they are.
- **A log or metric query reads only the hours of its window.** The Mixer
  keeps its flushed telemetry in a folder per hour, and a query read every
  folder, so it took longer as the files grew. It now reads the folders from
  one hour before its window on, the hour before for a record whose clock
  runs ahead of the Mixer's. On a store with about 30,000 log files, about 42
  hours of a running showcase on one workstation, a one-hour log query of one
  entity went from about 4.8 s to about 0.2 s, and a 24-hour one from about
  5.0 s to about 2.5 s, with the same results.
- **An error is logged as a warning while the process settles.** After a
  start, while the bus is down or a TCP client gear has no connection and for
  `logging.error_grace` (default `30s`) after it comes back, and while the
  process stops, an ERROR line is written as a WARN with its cause and
  `settling=true`. A failure that lasts longer is an ERROR. `"0s"` turns this
  off.
- **The reference spec `iso8583-v87-ascii` is now v3.1.1, and DE 14 (the
  expiry date) is no longer masked.** v3.1.0 classified DE 14 as cardholder
  data, so logs, the trail and every message view masked it. PCI DSS requires
  only the PAN to be unreadable where it is stored, and the expiry date alone
  identifies no card. DE 14 is now classified `none`. The PAN (DE 2) and the
  track data (DE 35, DE 45) stay masked. The examples and `billpay_rtp` refer
  to v3.1.1. A scenario that still refers to v3.1.0 keeps the old behaviour.

- **A gear logs a message at debug, not at info.** The ISO 8583 codec
  ("Codec message processed"), the ISO 8583 server ("Egress Processing"),
  the Bento output ("Bento Output Emitted") and the coat check daemon ("coat
  expired") wrote one info line for each message. On the showcase, two
  messages a second, that was 99% of the logs: about 36,000 lines an hour.
  At `info` a gear now logs its events, not its messages. To find the lines
  of one message by its `flux_id`, run the Rack at `debug`, or open the
  message in Studio from a tapped port.

- **Info carries events, not routine renewals.** A tap that a viewer renews
  without a change is logged at debug; its opening, a change, its closing
  and a refusal stay at info. The tap store logs its regular sweep at debug.
  On the showcase these were about 240 lines an hour.

### Fixed

- **A Mixer whose store recovers from an unclean stop starts again.** After a
  crash or a forced stop, the embedded NATS rebuilds the index of each stream,
  which takes longer as the store grows. The Mixer waited 5 seconds and then
  stopped it, so the next start had the same work to do and failed the same
  way. It now waits up to `snake.start_timeout` (default `"2m"`). A store that
  cannot be opened still fails the start at once.
- **One outage of the bus is a few log lines, not one each second.** While
  the bus refused its logs, a Rack logged "Failed to process log" at each try,
  once a second, and every line reached the Mixer once the bus was back. It
  now logs when shipping stops, once a minute while it stays stopped, and
  when the logs go out again, with how long it took and how many tries.
- **The bus logs a transient publish failure once a minute.** While the
  server was away or too slow, the bus logged each failed publish, from every
  caller, every time. It now logs one such failure a minute, with
  `similar_not_logged`, the number it left out. A timeout, a stalled
  connection, no server and a closed or reconnecting connection count as
  transient. Any other failure is still logged each time, at error.
- **A Mixer and its Snake stay online in the registry while they run.** The
  Mixer recorded their presence once, at start, and the liveness bucket
  dropped it after `registry.liveness_ttl`, so both were listed offline a
  few minutes later. The Mixer now renews both every third of the TTL.
- **A request that ends first no longer reads as a session bucket fault.**
  When a browser left a page before the Mixer read its session, the Mixer
  warned that the session bucket could not be read. It now says nothing for
  a request that ended.
- **A Rack shutdown is recorded in the audit trail.** `POST
  /api/v1/racks/{id}/shutdown` answered the command and then wrote "Not
  found" after it, so the audit trail took the request for a failure and
  kept no record of it. It answers once now, and records `rack.shutdown`.

- **A metrics query keeps to its `until`.** `GET /api/v1/telemetry/metrics`
  read `until` and then left it out of the query, so the answer ran to the
  newest point.
- **`GET /api/v1/specs/{name}/{tag}/doc` says why a stored spec has no
  protocol reference.** Only an ISO 8583 spec has one. For lookup data, a
  translation spec or an ISO 20022 spec, the route answered 422 with the
  loader's error, as if the spec were broken. For an ISO 20022 spec, the error
  also asked for a change that is wrong. It still answers 422, and the message
  now names the kind and tells you to read the document itself.

- **The protocol reference shows where each part of a composite sits when
  the spec gives the ranges in its wire section.** A spec can write the
  ranges of a positional composite under the field's own `wire` or under
  `wire.fields`. The codec reads both, but the reference, the spec views and
  the message view of Studio read only the first. Now they read both, and a
  field that has its own ranges keeps them.
- **A log line keeps the cause of an error.** The lines that a Rack and the
  Mixer ship wrote each `error` attribute as an empty object, so "processing
  failed" never said why. The error is now its text, a group gives dotted keys,
  and a duration and a time are written as text.
- **A Mixer that cannot provision its stream says why.** On an encrypted
  store, every failure to provision the message stream was reported as a key
  that changed. A full disk read the same way. Now the key is named only when
  the server could not open the store of the stream. When the server has no
  room for the stream, the error says so and asks to free disk space or to
  lower the stream's max bytes. Any other failure keeps its own error.
- **A read session can list the open taps of a Rack.** A reader cannot open a
  tap, so the gears it can watch are the ones an operator tapped, and
  `GET /api/v1/racks/{rack}/taps` answered it 403. The list names each gear,
  when its tap expires and whether it shows clear values. Each call asks the
  Rack, within the limit of open requests of a read session.
- **A Rack answers each tap request once.** A Rack replaces its runtime when
  it enrolls, and the runtime it stopped went on answering on
  `flux.tapctl.<rack>`. With no gears, it answered `unknown_gear` to an open
  and an empty list to a list. The Mixer takes the first reply, so opening a
  tap failed or succeeded by chance, on every Rack that had enrolled since
  it started.
- **The ISO 8583 gears log `flux_id` as the message ID.** `codec_iso8583`
  and the ISO 8583 client and server wrote it as `0x` and the hex of the ID's
  text, so a log search for the ID did not find their lines. `message_id`
  on `GET /api/v1/telemetry/logs` still finds lines written the old way.
- **A decoded message carries the parts of a positional field under their
  aliases.** A spec can give a part of a field an `alias`, such as
  `txn_type` for the first part of DE 3. The decoding `codec_iso8583` stored
  the part only when the wire layer made the field a composite. A positional
  field that stays a string, so that it still accepts a short value, kept
  its parts inside the whole value, and a mapping or a responder rule could
  not read them. The codec now cuts the parts at their lengths when they add
  up to the length of the value, and stores each part that has an alias. The
  parts of a sensitive field get no key of their own.
- **A Rack that enrolls while a scenario is activated gets the scenario.**
  The Mixer pushes the active scenario to a Rack after it enrolls, and skips
  that push when an activation already reached the Rack. A Rack listens for
  its scenario only after it receives its Passport, and
  `enrollment.push_delay` is the time the Mixer gives it for that. An
  activation in that time did not reach the Rack, but it still made the
  Mixer skip the push, so the Rack ran no scenario until the next
  activation. Only an activation after the push delay makes the Mixer skip
  the push now.
- **The trail records the commands of a load run.** A start, stop, rate
  change or reset sent to `POST /api/v1/control/sim/{action}` that a gear
  acknowledged writes a `sim.<action>` record. The record names the gear, and
  the run, the test case, the scenario and the rate the command carries. A
  command that no gear acknowledged is not recorded.
- **`GET /api/v1/entities/stats` names the kind of each entity.**
  `entity_type` was empty for every entity, because no exporter sends it. The
  Mixer now reads it from the entity ID, which carries the kind: `MIXER`,
  `RACK`, `GEAR`, `PORT_INPUT`, `PORT_OUTPUT`, `WIRE` or `SNAKE`, as the logs
  name it. This also works for Racks of earlier releases.
- **`GET /api/v1/topology/calm` keeps what the views read from the
  scenario.** The Mixer dropped `meta.mixer_region` and the `labels` of gears
  and wires when it activated a scenario. The served architecture drew the
  Mixer outside every region and named the far side of a socket by its
  address, not by the labels of its gear. `GET /api/v1/scenario/active`
  now returns these fields too. A scenario activated before the upgrade gets
  them when it is activated again.
- **The live metrics of a Rack change together.** A Rack sent each metric
  point as its own message, and the Mixer updated its live metrics one point
  at a time. A read could show a wire's count from one export next to its
  gear's count from the export before. Now a Rack sends each export as one
  batch of at most `telemetry.max_batch_size` points, and the Mixer applies a
  batch in one step. A Mixer of an earlier release accepts these batches.
- **`--min-level` and `min_level` keep that level and every level above it.**
  The log query kept the named level only, so `fluxrig logs --min-level WARN`
  did not show errors, and a level in lower case found nothing. A name that
  is not a level now answers 400.
- **A stored log line keeps the place in the code that wrote it.** The Rack
  and the Mixer write it as `code.file.path`, `code.function.name` and
  `code.line.number`. The Mixer read only the older names, so `source_file`,
  `source_func` and `source_line` stayed empty. The OTLP export of the logs
  now carries `code.filepath` and `code.lineno` for these lines.

- **A log line names its source once, from the root of its module.** The
  Mixer wrote the source of each line twice, as `code.file.path`,
  `code.function.name` and `code.line.number`, and again as `source`. It
  now writes only the `code.*` attributes. A path from the module cache
  read `github.com/jaab-tech/fluxrig@v0.18.0/pkg/...`, with the version that
  go.mod requires rather than the version that was built; it now reads
  `pkg/...`, for the engine and for fluxrig-ent.

## [v0.18.0] - 2026-12-14 {#v0180}

### Upgrading

- **`fluxrig scenario permissions` grants each Rack its wire consumers by
  name.** A Rack may create, look up and reset the consumer of each wire it
  reads, and no other consumer on that wire's subject. A NATS that gives each
  Rack its own user needs the permissions generated again.
- **A database that the Mixer creates is in the DuckDB 2.0 format.** DuckDB
  2.0.1 creates `flux.duckdb` in a format that DuckDB 1.5 cannot open. A
  database that an earlier Mixer created keeps its format, and an earlier
  Mixer can still open it after this one wrote to it. A tool that reads the
  database of a new Mixer needs DuckDB 2.0 or later.

### Added

- **The Mixer keeps versions of scenarios in its content store.**
  `POST /api/v1/scenarios` files a scenario under `name:tag`, as
  `POST /api/v1/specs` files a spec. The same bytes again are the same
  version, and a tag that names other bytes answers 409.
  `GET /api/v1/scenarios` lists every version, newest first, with its hash,
  and marks the version that runs as active. `GET /api/v1/scenarios/{name}/{tag}`
  returns a document, by tag or `latest`.
  `POST /api/v1/scenarios/{name}/{tag}/activate` activates a stored version,
  and the audit trail records its URN and its SHA-256. With several Mixers, a
  Mixer without the lease sends an upload to the lease holder.
- **`POST /api/v1/scenarios/validate` checks a scenario and stores nothing.**
  It answers `valid` and a list of issues, each with a severity and a line.
  An error is what an upload refuses. A warning is what an upload accepts,
  for example a deploy to a Rack that is not active or a spec that is not in
  the store.
- **A browser session opens the API.** `POST /api/v1/session` with the token
  sets a session cookie, which lasts `api.session_ttl` (8 hours by default),
  and `DELETE /api/v1/session` ends it. A request that changes something and
  has only the cookie must send the header `X-Fluxrig-Console: 1`. Without
  it the Mixer answers 403 and records the refusal. A request with the bearer
  token does not need the header. A session is valid only on the Mixer that
  made it: behind a load balancer, keep each session on one Mixer.
- **`fluxrig scenario calm` and `GET /api/v1/topology/calm` describe a
  scenario as a [CALM](https://calm.finos.org) 1.3 architecture.** Racks and
  the Mixer are `system` nodes, gears are `service` nodes, and a zone is a
  `network`. What is specific to fluxrig is in the `metadata` of each node.
- **`GET /api/v1/records` with `latest=true` keeps the latest entries at its
  limit.** Without it the query keeps the first entries, so a long range did
  not show the last events. The entries stay in time order, and `truncated`
  tells that the limit cut the list.
- **A load run can report while it runs.** A `sim.start` with
  `progress_every` (100 ms or more) makes the observer send reports marked
  `interim` until the run ends. `POST /api/v1/control/sim/start` accepts
  `run_id` and `test_case`. When the active scenario is in the content store,
  the Mixer adds its URN and its hash to the command.
- **`sdk.DeferAck` lets a gear acknowledge a bus message when its work is
  done.** A gear that hands a message to work that ends later calls it in
  `Process`, and calls the function it returns when the work ends: nil
  acknowledges the message, an error has the bus deliver it again. Until then
  a reload or a lost consumer delivers it again. On a wire in memory there is
  nothing to defer.
- **Three Rack limits that were fixed in the code are settings.**
  `rack.stop_quiesce_timeout` (5s) bounds how long a reload or a shutdown
  waits for the hot lane to empty before it stops the gears.
  `rack.handler_stop_wait` (5s) bounds how long removing a wire waits for a
  handler that is still running. `rack.control_queue_size` (100) is how many
  commands each gear holds before it reads them.
- **The Mixer deletes the consumers of wires that the active scenario no
  longer reads.** The Mixer that holds the lease checks every
  `mixer.wire_consumer_prune_interval` (1 minute; `0s` turns it off). It
  leaves a consumer that a Rack still reads. A consumer that no Rack reads
  for `snake.wire_consumer_inactive_threshold` is deleted by the server; that
  Rack setting is `0s` by default, which takes the stream's
  `stream_max_age`.

### Changed

- **Built with Go 1.27.5 and Bento v1.23.0.** Bento v1.23.0 needs Go 1.27.4
  or later. `go.mod` names Go 1.27.5, the latest patch release, and a build
  from source needs that Go or a newer one.
  The other direct dependencies with a newer release move too: DuckDB
  (`duckdb-go` v2.20001.0), `moov-io/base` v0.69.0, `moov-io/iso8583`
  v0.26.6, `moov-io/rtp20022` v0.12.6, `golang.org/x/mod` v0.44.0 and
  `golang.org/x/sys` v0.51.0.

### Fixed

- **`rack.handshake_interval` sets how often a Rack sends its sync probes
  again.** The Rack read the setting and then used a fixed 500 ms.
- **The scenario diagram labels the link to the bus TLS, not mTLS.** The bus
  has server TLS only.
- **The Rack builds static again, at 41 MB instead of 98 MB.** The `fluxrig
  record` commands linked the Mixer's telemetry package, and with it DuckDB,
  so the Rack needed cgo and could not run from a `scratch` container. The
  object store and OTLP clients now live in `pkg/ingest/transport`, which does
  not link DuckDB. `make build` builds the Rack with `CGO_ENABLED=0`, and
  `make lint` fails when anything the Rack links needs cgo
  (`check-rack-no-cgo`). Sizes are stripped linux/amd64 builds with Go 1.26.11.
- **The Rack's log WAL holds to `store.wal_max_size_mb`.** The size was
  checked only after a batch shipped, and only logged a warning, so during
  an outage the WAL grew until the disk was full. The shipper now drops the
  oldest lines while the WAL is over its cap, also while the bus refuses,
  and logs how many it dropped.
- **The payment switch example loads a spec that ships.**
  `examples/scenarios/payment_switch_two_regions.yaml` named
  `specs/switch_v87.yaml`, which is in no repository. It now reads
  `examples/specs/iso8583-v87-ascii.yaml`, which has every field the switch
  routes and correlates on.
- **The example Mixer configuration says the API token is required.**
  `examples/configs/fluxrig-mixer.toml.example` shows `api.auth_token` and
  `FLUXRIG_API_AUTH_TOKEN`. Without one, the Mixer does not start.
- **Built with Go 1.26.12 and `golang.org/x/net` v0.64.0.** They fix
  GO-2026-7052, GO-2026-7051, GO-2026-7049, GO-2026-7039 and GO-2026-7037 in
  `net/http`, `net/http/httputil` and `mime/multipart`. `govulncheck` traced
  them to code that calls `net/http`, including the Mixer API, and finds
  nothing now.
- **`go-openapi/swag` `yamlutils` and `jsonutils` v0.27.1.** They fix
  GHSA-hwp8-w8pv-xq8f (YAML alias expansion in `YAMLToJSON`) and
  GHSA-xh24-9qpg-8w28 (stack overflow in `jsonutils`). The Mixer links them
  through its OpenAPI packages. `/swagger/` serves the spec built into the
  binary, and no outside YAML or JSON reaches the affected functions.
- **JSON numbers from a Bento input stay numbers on the next gear.** Bento
  reads a JSON number as text, and the message carried it as text over the
  bus. Whole numbers now arrive as integers and fractions as floats. A whole
  number too large for a 64-bit integer stays text, so no digit is lost.
- **A wire on the bus keeps its place across a scenario reload and a Rack
  restart.** A reload deleted the consumer of each bus wire, and the new
  consumer started at new messages. A message published while the gears or
  the Rack restarted, or received and not yet acknowledged, never arrived,
  also on the guaranteed lane. Each wire now reads through a durable consumer
  of its own, named for the Rack and the wire. A reload or a restart binds it
  again and resets it to the first message not acknowledged, so a message can
  arrive two times.
- **The Bento gear acknowledges a message from the bus when its output has
  written it.** It acknowledged the message when it entered its input queue,
  so a reload, a stop or a crash lost what the queue and the pipeline held,
  and an output that failed lost the message too. A failed output now has the
  bus deliver the message again. A wire in memory has no acknowledgement and
  keeps the earlier behaviour.
- **A Rack that creates the consumer of a wire starts it at the time of the
  activation.** It started at new messages, so what a Rack that applied the
  activation first sent before this one subscribed never arrived. The Mixer
  keeps the time with the active scenario and sends it with every push, so a
  Rack that connects after the activation, or whose consumer passed its
  inactivity limit, starts there too. A scenario activated before this
  version has no time kept: its new consumers start at new messages until
  the next activation.
- **A message that reaches a wire before its gears start waits for them.**
  The Rack gave it to a gear that had not started. A gear that could not take
  it, such as one with a full input queue, held up the sync probe of the wire
  behind it, and the scenario failed on the convergence timeout. A wire that
  resumes after a reload gets such messages first.
- **A bus consumer replaced before its first acknowledgement resumes at its
  first pending message.** It started at sequence 1 of the stream, so it
  delivered again every message of its subject that the stream held.

## [v0.17.1] - 2026-12-08 {#v0171}

### Fixed

- **A Mixer that lost its trail no longer writes over the copy in its sink.**
  Before its first seal, the sealer reads the newest seal of an S3 or NATS
  sink. When the sink holds a seal the trail does not, it seals nothing,
  counts `flux.mixer.record.sink_mismatches`, and `fluxrig record verify`
  answers 409, also while the trail is empty. The sink never replaces another
  seal under its key. A new `record.sink_prefix` starts a new chain beside the
  old one.
- Built with `nats-server` v2.15.3, which fixes a possible queue subscription
  weight amplification and two races, and `nats.go` v1.56.0. Also
  `fxamacker/cbor` v2.10.0, OpenTelemetry v1.48.0, and patch releases of the
  moov modules.

## [v0.17.0] - 2026-12-07 {#v0170}

### Added

- **Audit trail** (optional, `[record]`). The Mixer seals records in an
  Ed25519-signed hash chain. `fluxrig record` and `/api/v1/records` query,
  export, verify and write them, and every read and write is itself recorded.
  A copy of each seal can go to a local, S3, NATS or OTLP sink, and `verify`
  compares the trail with the newest seal of an S3 or NATS sink. The trail
  needs `record.emit_control_plane`, and a remote sink's host in
  `record.sink_hosts`.
- **Observer gear** (experimental). It measures the round trip between
  requests and their replies, for any protocol, and never changes or holds
  traffic.
- **Run reports** (experimental). A gear that a run controller starts reports
  counts, result codes and latency on `flux.runstats.<controller>.<rack>`.
  With a NATS user for each Rack, a Rack reports only under its own name.
- **Conductor metrics**: requests and replies by outcome, expired tickets, and
  the round trip by destination.
- An `experimental` gear status, between `stable` and `roadmap`.
- Specs take a `wire:` subsection per field, `enc: BCDTrack`, and responder
  defaults in the simulation section.
- The HTML reference shows the generator section, and folds value lists.

### Changed

- **BREAKING: a binary field in a fluxMsg is bytes, not hex text.** A decode
  and encode round trip no longer doubles it. A consumer that read hex text
  must read bytes.
- The reference spec is `iso8583-v87-ascii:v3.1.0`. Its responses echo DE 41
  (0110, 0210) and the STAN (0410, 0810). Scenarios pinned to `v3.0.0` run as
  before.
- A spec is refused when it repeats an alias, uses the `iso8583.` namespace,
  or names an unknown `usage`. A rule without `usage` is `optional`.

### Fixed

- Built with `golang.org/x/net` v0.62.0 and `klauspost/compress` v1.20.2
  (GO-2026-6866, GO-2026-6860, GO-2026-6865). No fluxrig code reaches them.

### Known issues

- A Mixer that loses its store starts a new chain. In an S3 or NATS sink, its
  seals can replace those of the old chain, and `verify` does not fail. Set a
  new `record.sink_prefix` before such a Mixer starts again. The audit trail
  reference describes the mitigations.

## [v0.16.0] - 2026-11-23 {#v0160}

### Added

- **`delete_on_restore` for the Coat Check `restore` mode, off by default.**
  By default a restored entry stays until its TTL and then sends
  `flux.event.timeout`, so **that event does not mean that no reply came**.
  Earlier versions do the same. With the option on, `restore` removes the
  revision that it restored and the key does not time out, unless the reply
  comes at the expiry or the removal fails. A repeated reply, or a second
  restore of the key, then follows `on_missing`. The Rack needs no new NATS
  permissions.

### Changed

- **`moov-io/iso8583` v0.26.4.** A Track 2 (field 35 of the shipped specs)
  that ends right after the service code, with no discretionary data, now
  encodes and decodes if its expiry is a valid year and month. ISO/IEC 7813
  allows it. Before, the codec refused it with `invalid track data`. With an
  expiry that is not valid it is still refused, now with
  `invalid expired time`.

- **`moov-io/rtp20022` v0.12.3 and `moov-io/base` v0.68.2.** The RTP
  messages, their validation and the masking of the values that break a rule
  are unchanged. `golang.org/x/net` v0.61.0, `x/crypto` v0.58.0, `x/sync`
  v0.24.0 and `x/text` v0.43.0 come with them.

### Fixed

- **A Coat Check daemon no longer loses a timeout to the expiry of the
  bucket.** Since v0.13.0 the
  server could remove an entry a moment before the daemon's timer fired. The
  daemon read that as a delete and never sent `flux.event.timeout`, with
  nothing in the log. The expiry of the server is now the timeout as well,
  and a daemon sends one event for the expiry of an entry that it saw.
- **A Coat Check daemon that starts takes up the entries already parked.**
  It saw only new ones, so an activation, which restarts the gears, lost the
  timeouts that were pending. An entry that expired while no daemon ran
  still has no event: the bucket marks it like a deleted entry, so an event
  for it could be a false timeout. **A scenario that acts on the event gets
  events that were lost before.**
- **A Coat Check entry that is parked again keeps a TTL.** The second park
  stored it with none, so it lived for up to `max_ttl` (default `5m`) when no
  daemon removed it, whatever its own TTL. It now takes the TTL of the last
  park. Entries written by an earlier version keep the lifetime they have.
- **A Coat Check TTL under one second, or with a fraction, works.** A TTL
  under a second, which the schema accepts, failed the write to the bucket,
  and with it the message when `await_store` is on. A fraction was dropped.
  The bucket now rounds a TTL up to whole seconds, and the daemon times out
  at the exact TTL.
- **Built with Go 1.26.11.** It fixes GO-2026-6859 in `net/http`: with
  `MaxBytesReader`, an HTTP/1 handler that reads the request body while it
  writes the response header can crash the server. `govulncheck` flagged the
  code because it calls `net/http`, and finds nothing reachable now. The
  Mixer API handlers that use `MaxBytesReader` read the body before they
  answer.

## [v0.15.1] - 2026-11-21 {#v0151}

### Added

- **`enrollment.push_timeout`** (default `10s`) bounds the push of the active
  scenario that follows an enrollment.

### Fixed

- **A Rack that enrolls again gets the active scenario from the Mixer.** In
  v0.15.0 the push that follows a Hello was dropped every time, with nothing
  in the log: a Rack that restarted ran the copy of the scenario it had saved,
  and a Rack that was down when a scenario was activated did not get it when
  it came back. An approval still pushed the scenario. The push now runs
  until the Mixer stops, bounded by `enrollment.push_timeout`.

## [v0.15.0] - 2026-11-21 {#v0150}

**Before upgrading.** Three changes can stop something that runs today.
Read [Upgrading](reference/upgrading.md#v014-to-v015), and upgrade the Mixer
and every Rack together.

- **The Mixer and the Racks must run the same version.** The Mixer sends a
  Rack its status, its commands and its passport on
  `flux.agent.notify.<rack>.<machine-id>`, not on
  `flux.agent.notify.<machine-id>`. A Rack of v0.14 listens on the old subject.
- **A trusted Wasm key file whose vendor name is not 1 to 64 letters, digits,
  `-` and `_` is ignored**, with a Warn. A module signed with that key is then
  refused at import, unless the import allows unsigned modules. Rename the
  file in `wasm.trusted_keys_dir`.
- **Deleting a key file from `wasm.trusted_keys_dir` no longer stops trusting
  the vendor.** The trusted keys now live on the bus, and the keys directory
  only adds the vendors that the bus does not hold yet. Use
  `fluxrig wasm keys revoke`.

### Added

- **Mixer HA on an external NATS.** With `snake.external = true` (default
  `false`) the Mixer starts no embedded NATS and uses the NATS cluster at
  `snake.url` that the operator runs. Several Mixers on one cluster give HA.
  Every Mixer serves the API, and the Racks talk to NATS directly.
  `snake.replicas` (default 1) sets the copies of each stream and bucket. More
  than 1 needs `snake.external`, and the Mixer warns below 3. At startup the
  Mixer needs NATS 2.15.0 or later with JetStream, and a cluster when replicas
  exceed 1. A NATS, stream or bucket that is not ready yet is tried again for
  `snake.form_timeout` (default `2m`). The default stays one Mixer on the
  embedded NATS, as in v0.14. The operator keeps the NATS store and its
  encryption at rest.
- **The write lease.** With `registry.lease_enabled` (default `false`) one
  Mixer holds a lease and does every control write. The others forward each
  control write to the holder and wait up to `mixer.forward_timeout` (default
  `5s`). Reads run on every Mixer. With no holder, a control write answers 503
  and can be tried again. The lease expires after `registry.lease_ttl`
  (default `30s`) without a renew, and the holder renews every
  `registry.lease_renew` (default `10s`), at most half of the TTL. Every Mixer
  must share the cluster key. A Mixer that does not hold the lease still
  follows the active scenario, polling it every `mixer.follow_interval`
  (default `5s`), and shares one queue group for Hello and heartbeats so each
  message is handled once.
- **Lease visibility.** With the lease on, `/health` names the holder
  (`holder`, `holder_since`, `renewed`, `held`) and the Mixer exports
  `flux.mixer.lease.held` and `flux.mixer.lease.transitions`.
- **One spec store and one Wasm catalog for every Mixer.** Specs live in
  `registry.spec_bucket`, keyrings in `wasm_keys`: a spec or key trusted
  through one Mixer counts on every Mixer. The keyring is in the API
  (`GET /api/v1/wasm/keys`, trust and revoke by vendor) and in the CLI
  (`fluxrig wasm keys list`, `trust`, `revoke`).
- **Telemetry storage for several Mixers.** `observability.storage.type`
  (default `local`) can be `s3`, `nats` or `otlp`, all needing the lease. Only
  the holder reads the telemetry stream and confirms each batch once the store
  has it, so a new holder continues from the last confirmed batch. The holder
  commits a batch every `observability.storage.batch_interval` (default `15s`).
  With `otlp` the Mixers keep no telemetry (queries answer 501) and one batch
  can arrive twice.
- **A Rack survives its server.** After `snake.failover_after` (default 2)
  publishes that find no stream, the Rack reconnects to another server of
  `snake.url`. A lost subscription consumer is replaced and resumes at the
  first unsettled message, with at most one duplicate. Each Rack has its own
  reply inbox, `_INBOX_<rack>`, and a Rack that starts before any Mixer waits
  for streams instead of exiting.
- **`fluxrig scenario permissions` writes one NATS user per Rack**, limited to
  the subjects that Rack uses. Gear manifests declare the rest in
  `sdk.Manifest.BusNeeds` (events read, buckets used), which the command
  reads. Generate the users again when a scenario changes.
- **Client certificates and credentials for NATS.** A Mixer or a Rack presents
  `snake.client_cert_file` with `snake.client_key_file`, or a
  `snake.credentials_file`. Set both certificate files or neither.

### Changed

- **A client of NATS notices a silent server in about 15 to 20 seconds.**
  `snake.ping_interval` (default `5s`) and `snake.max_pings_out` (default 3)
  set the pings of every connection. Before, the client defaults (a ping every
  2 minutes, 2 unanswered) kept a client on a crashed or cut server for
  minutes. Both values must be positive.
- **A message of the guaranteed lane that a consumer sent through a NATS
  server that died arrives again after 10 seconds, not 30.**
  `snake.ack_wait` (default `10s`) is how long a guaranteed-lane or durable
  consumer waits for an acknowledgement before it delivers the message again.
  Before, it was the JetStream default, 30 seconds. It must be longer than
  `snake.operation_timeout`: a shorter value would deliver every slow message
  twice, and the Mixer and the Rack refuse it.
- **A connection event that a reader's consumer sent through a NATS server
  that died arrives again after `snake.ack_wait`, not after `max_event_age`.**
  Before, the event came back as old as `max_event_age` and the reader dropped
  it, so a connecting client got no logon. `max_event_age` of each entry of
  `ports.events` must now be longer than `snake.ack_wait` (`10s` by default),
  or the gear does not start.
- **A Rack sends the connection events and ships its log in batches.** What
  waits in a gear's event queue leaves in one batch, in order, and the log
  shipper sends consecutive lines in one batch too. Before, each item waited
  for the stream before the next one: across a link with a round trip of about
  220 ms to the stream leader, a busy Rack fell behind. `sdk.EventBatchPublisher`
  is the capability a native gear can use for the same.
- **A Wasm import that the bus does not take answers 503**, and nothing is
  imported. Before, the import succeeded with a Warn and the module stayed on
  the Mixer's disk, where no Rack could fetch it. The catalog
  `GET /api/v1/wasm/catalog` answers 503 when the bus cannot answer, and the
  status of a module names its vendor (`Trusted: <vendor>`, else `Untrusted`).
- **An API request that failed because the cluster could not answer yet
  answers 503**, not 500 or 400: no Mixer holds the write lease, or JetStream
  elects a leader or has no stream that answers. The request can be tried
  again.
- **A Rack keeps its gears when the Mixer sends again the scenario they run.**
  Before, each copy restarted every gear. An activation still restarts the
  gears, once per activation. A Rack with no identity keeps sending Hello
  after `rack.enrollment_timeout` (default `15s`) until a passport arrives.
  The embedded NATS server now logs to the Mixer log, and a Rack no longer
  purges its messages from the stream when its scenario changes.

### Fixed

- **A graceful stop of `io_iso8583` logs no `accept error`, and `Stop` is safe
  to call twice.** The accept loop logged an error for each retry until
  `Stop`, and the second `Stop` panicked.
- **Telemetry keeps UTC on a Mixer whose host is not in UTC**, uses
  `telemetry.stream_name` for its connection (it used `flux-telemetry`),
  and keeps `logging.level` on stdout after enrollment. A refused NATS
  permission is now logged at ERROR with the connection name.
- **A Rack starts a scenario when a sync probe takes longer than 500 ms.**
  Before, the Rack never saw that its probe had arrived, failed the scenario
  at `rack.convergence_timeout`, and after five attempts left it in the dead
  letter queue.
- **Subscriptions and replaced consumers stop with the bus.** A durable
  subscription is created with a bounded wait and the replica count of its
  stream, and the consumer that shares Hello and heartbeat across the Mixers
  takes `snake.replicas` copies. One dead NATS server replaces a live consumer
  once, not twice, and a guaranteed-lane batch awaits each acknowledgement
  with its own budget instead of one timer for the whole batch.
- **Failover counts what the server did.** A publish a caller cancels is no
  longer counted as a missing stream, while every timeout counts, including
  one where the caller's own deadline expired. The failover probe gives up
  when its own timeout ends even if the request is stuck, and a write that
  cannot be flushed is bounded by `snake.operation_timeout` instead of the
  client's one-minute default.
- **A poison message is routed to the dead letter queue once**, a write to
  that stream that fails leaves the message for redelivery (counted as
  `DLQFailures`), and opening an events reader no longer blocks its own
  `Close`.
- **Shutdown paths stop cleanly.** A push to a Rack after enrollment stops
  when the Mixer shuts down, a scenario activation no longer holds the
  controller lock while it publishes to every Rack, a stalled lease read,
  renew or holder lookup is bounded, a telemetry batch taken over is committed
  once, a live emission cannot overtake the parked suffix, and the outbox
  drain is linear in the queue size. `fluxrig-mixer --repair` works with a
  store with TLS configured, `/api/v1/control/sim` refuses a gear name that
  is not one subject token, `/health` reports `"unavailable"` when it cannot
  read the lease, `/api/v1/config` removes credentials from `snake.url`, and a
  testbed failover run is wired into the nightly.
### Security

- **ISO 8583 closed-set violations no longer log or return the value.** The
  rejection reason said `carries %q value`. It now says `carries (value
  withheld)`. The value reached the Warn log, the rejection error and the
  `error.message` metadata of the error port. ISO 20022 already masked it.
- **The Mixer warns at startup about telemetry and key exposure.** It warns
  when the telemetry store is shared, when S3 or OTLP uses plaintext, when the
  external NATS URL is not TLS, and when a credential or key file is
  world-readable.
- **S3 telemetry objects request SSE-S3.** The Mixer sets
  `x-amz-server-side-encryption: AES256` on each upload. Before, the bucket
  policy was the only encryption.

## [v0.14.0] - 2026-11-01 {#v0140}

**Before upgrading.** Four changes can stop something that runs today. Read
[Upgrading](reference/upgrading.md#v013-to-v014), and upgrade the Mixer first.

- **A gear option that the gear does not declare is refused**, also in a scenario
  that is already active: the Rack refuses it when it applies the scenario.
- **The Wasm gear applies `memory_limit_pages`**, and a module that declares more
  memory than the limit does not load.
- **A Wasm module from `snake://` with no valid cluster signature does not run.**
- **`snake.stream_subjects` must not include `flux.evt.>`.**

### Changed

- **BREAKING: the reference ISO 8583 spec packs a standard bitmap.** It packed one 128-bit bitmap on every message and never set bit 1, so a peer that follows ISO 8583 read the second half as data. The spec now declares an 8-byte primary bitmap, and a secondary bitmap only when a field above 64 is present, announced by bit 1. The spec's version is now `3.0.0`: a Mixer that already holds `v2.2.0` keeps serving the old layout under that name. Upload the spec and change each `v2.2.0` reference to `v3.0.0`. Reported by [Galih Lasahido](https://github.com/galihlasahido).
- **BREAKING: the Mixer refuses to start without its API.** With no `api.auth_token`, or an API port that is in use, it used to report ready with no management API. It now exits with code 1 before it reports ready, and an API that stops later stops the Mixer. Set `api.auth_token`, or `api.auth_disabled_dangerously = true` for a test.
- **A gear configuration with a key that the gear does not declare is refused.** Before, a misspelt option was ignored and the default stayed in force. This applies at the top level and in every nested object the schema describes with properties. The Mixer refuses the scenario on import, a dry run included, with a 400 naming the gear and the key. A Rack refuses it when it applies the scenario. The key `labels` stays allowed at the top level. Free-form gears declare `additionalProperties: true`. **A scenario using an undeclared key now fails to import. Remove the key.** Known case: `name` in `codec_iso8583`, which nothing reads. The conductor and `io_tcp` schemas now declare `valet.max_in_flight` and `tags`.
- **The Wasm gear applies `memory_limit_pages`, default now 256 pages (16 MiB).** Before, the option had no effect and a module could grow to 4 GiB. The old 16-page default sat below what a module with a 1 MiB stack declares. **An over-limit module no longer loads. A scenario pinning `memory_limit_pages: 16` fails with such a module. Raise the value or remove the key.**

### Added

- **Durable connection events.** `io_iso8583` publishes `opened` and `closed`, in server mode and in client mode, on `flux.evt.conn.<rack>.<gear>`. A `closed` event carries a `reason`: `peer_closed`, `idle_timeout`, `read_error`, `invalid_frame`, `closed_by_command`. A `bento` gear reads them through `ports.events`. Each event arrives as one message with the `conn.id`, so a server can send a logon to a silent client. Several gears can read the same events. A reader that was down receives what it missed inside `max_event_age` (default `30s`). A failing event is redelivered up to `max_deliver` (default 5). A socket never waits for the bus. Each gear's events pass through a bounded queue (`event_queue_size`, default 1024). When the bus is down, an event waits in the Rack outbox. A full outbox drops it with a Warn. The events need a Mixer, also for two gears on one Rack. `publish_events` (default `true`) turns them off. The Mixer provisions the `flux-events` stream, with `snake.events_max_age` (default `1h`) and `snake.events_max_bytes` (default 256 MiB). **A `snake.stream_subjects` that includes `flux.evt.>` collides with this stream.** Native gears read the events with `pkg/events`.
- **`io_iso8583` reply handling and conductor observability.** `on_missing_connection` (server mode, default `drop`) sets what the server does with a reply whose connection is gone. `drop` refuses the reply, as before. `same_remote_ip` sends it on the newest active connection from the request's remote IP. `same_listener` sends it on the newest active connection of the server. A reply for a live connection is never redirected. Behind a NAT or concentrator sharing one IP, `same_remote_ip` can reach another terminal of that IP. Client mode needs no such option. `stop_timeout` (default `5s`) bounds shutdown waits for connection handlers and their events. `0s` does not wait. The conductor logs why a message leaves on the error port. `no_key`, `no_route` and `no_destination` write a Warn. `timeout` and `unmatched_reply` write a Debug. Each line has the reason, the flux id and the connection. It adds the route, destination or missing field where known. It never carries the correlation key value.

### Fixed

- **Wasm module trust and guest memory handling.** A Rack refuses a catalog Wasm module it cannot verify. A `snake://` module with no cluster signature ran with a warning, and ran silently when the Rack had no key. Both now fail at gear start. A `file://` module can still run unsigned for development. The gear decodes a reply before freeing it. The gear frees the input of a dropped or failed message. A returned input block is freed once, not twice. A null-returning `alloc` is now an error. The host no longer writes a message at address 0.
- **`io_iso8583` shutdown and scenario topology.** Connection handlers stop before Stop returns. A graceful Rack stop ends when connections stop reading. Sockets stay open for replies until `Stop`. A handler that was busy stops reading too. `Stop` is twice-safe. The Mixer records every gear, port and wire in its topology registry. A unique index on `(machine_id, type_id)` kept one row per kind per machine and logged `entity name already exists` for the rest. Migration 3 drops the index on Mixer start. The data is kept.
## [v0.13.1] - 2026-10-25 {#v0131}

### Added

- **New timeouts.** `snake.dlq_publish_timeout` (default `5s`, Rack and Mixer) bounds how long one dead letter publish waits for the server. Before, it had only the client's default. `fluxrig check --timeout` (default `5s`) bounds each network check to one attempt. A zero or negative value uses the default. `api.approval_push_timeout` (default `10s`) bounds the push of the active scenario to a Rack that an operator approves.

### Fixed

- **A Rack approved after an activation gets the active scenario.** A pending Rack was not a target of the activation or of the push after its enrollment, so after approval it ran no global gear until something else pushed. Approval now pushes the active scenario to it once. The push does not stop when the client that asked for the approval disconnects.
- **`fluxrig check` is strict and fast.** `fluxrig check -c` reports a configuration that does not load. Before, it ignored the error, so a misspelled key or a bad duration passed while the Rack or Mixer refused to start. `fluxrig check` answers in seconds when the bus is down. Before, it went through the bus client's reconnect loop, about 50 seconds.
- **ISO 8583 fixes.** `iso8583-tool -mode decode` keeps the declared width of a fixed-length field, as `codec_iso8583` does since v0.13.0. STAN `000001` printed as `1`. `io_iso8583` `tpdu_swap` now does what it documents. With `tpdu_enabled`, `preserve_headers` and a 5 byte TPDU, a server reply now carries the TPDU with its destination and source addresses exchanged (`60 DDDD SSSS` becomes `60 SSSS DDDD`). Before, the option was never read and the reply carried the request's TPDU unchanged. Set `tpdu_swap: false` to keep the old behavior. Contributed by [Galih Lasahido](https://github.com/galihlasahido). `io_iso8583` client mode keeps a preserved binary header valid. The header is stored hex-encoded in `iso8583.raw_header`, as in server mode. A header with bytes of 0x80 or above made the message fail validation. Contributed by [Galih Lasahido](https://github.com/galihlasahido). The `payment_switch_two_regions` example loads and declines correctly. The decline builders set `root.mti` and `root."39"`, which the encoder does not read, so no valid response was produced. They now set the metadata key `iso8583.mti` and the field `iso8583.field.39`. The `ports` declaration of the builders moved under `config`, where the gear reads it. Contributed by [Galih Lasahido](https://github.com/galihlasahido).
- **A file `wire.source` cannot leave the spec's directory through a symlink.** The read goes through `os.Root` on that directory.

### Security

- **Built with Go 1.26.10 and `golang.org/x/net` v0.60.0.** `govulncheck` found 23 known vulnerabilities that the code can reach: 18 in the Go standard library and 5 in `x/net`. It finds none now. A binary built from this release is not affected. A binary built from an earlier release, or one you build with an older Go, still is.
## [v0.13.0] - 2026-10-20 {#v0130}

**Before upgrading,** follow [Upgrading fluxrig: from v0.12 to v0.13](https://fluxrig.org/docs/reference/operations/upgrading#v012-to-v013). It gives the steps in order. The BREAKING entries below explain each change.

### Added

- **ISO 20022 support.** New gears `codec_iso20022` (pacs.008/pacs.002, driven by a protocol spec) and `translate` (field maps between specs), plus the bridge tutorial, which `make test-robot-billpay` runs.
- **Mixer spec store and scenario delivery.** `POST /api/v1/specs` and `fluxrig spec import --api` file an artefact that the Mixer checks with its kind's loader. The Mixer sends each Rack the specs its gears name, so a Rack runs a translation with none of its files. `fluxrig scenario import --api --activate` activates after the import.
- **Delivery resilience.** Conductor overload shedding sheds on the error port past `valet.max_in_flight` (default `0`, unbounded). An offline outbox parks bus-bound emissions in memory (`rack.outbox_max_messages`, 10000 by default) and drains on rejoin. A restart with a non-empty outbox loses it. A dead letter queue keeps a message no consumer can process in the `flux-dlq` stream instead of dropping it.
- **Operator tooling and housekeeping.** `fluxrig-mixer --repair` diagnoses a managed stream (healthy, drifted, absent, unreadable) and fixes or recreates it, reporting what was discarded. A telemetry retention sweep deletes old Parquet files. `fluxrig gears doc --write --skip-types` leaves gears undocumented, and `iso8583-tool` sends a bill payment with new auth flags.

### Changed

- **BREAKING: the reference ISO 8583 spec packs a standard bitmap.** `examples/specs/iso8583-v87-ascii.yaml` packed one 128-bit bitmap on every message and never set bit 1. A peer that follows ISO 8583 reads 16 hex characters of primary bitmap, so it read the second half as data, and its own messages did not unpack. The spec now declares an 8-byte primary bitmap, and a secondary bitmap only when a field above 64 is present, announced by bit 1. A peer that was built against the old layout must change with it. The spec's version is now `3.0.0`: a Mixer that already holds `iso8583-v87-ascii:v2.2.0` keeps serving the old layout under that name. Upload the spec and change each `v2.2.0` reference to `v3.0.0`. Reported by [Galih Lasahido](https://github.com/galihlasahido).
- **BREAKING: the Mixer refuses to start without its API.** With no `api.auth_token`, or an API port that is in use, the Mixer used to report ready with no management API. It now exits with code 1 before it reports ready, and an API that stops later stops the Mixer. Set `api.auth_token`, or `api.auth_disabled_dangerously = true` for a test.
- **BREAKING: the registry lives on the bus.** Rack records, the name index, scenario files and the active-scenario pointer now live in a JetStream key-value bucket (`registry.bucket`, default `fluxrig_registry`), not in the Mixer's DuckDB file. Every write is checked against the revision it read, so two Hellos that claim one name can no longer both succeed. Nothing is migrated. Each Rack enrolls again on its own (it waits in `pending` unless `enrollment.auto_adopt` is on, approve each one), import each scenario and activate it, and upgrade every Rack before the Mixer. A Rack of an earlier version under this Mixer stops authenticating. A Rack of this version works under an earlier Mixer.
- **`on_error: reject` emits on an `error` port.** `codec_iso8583`, `codec_iso20022` and `translate` send a rejected message out of their `error` port, so a scenario can answer the sender. An unwired `error` port still drops it.
- **Registry lifecycle.** A restarted Mixer restores its active scenario and reports it, pushing nothing on its own. Presence is separate from status, in a liveness bucket with 90 s expiry. New `[registry]` section: `bucket`, `liveness_bucket`, `replicas` (1), `max_value_size` (1 MiB), `liveness_ttl` (90s), `write_retries` (3), `sweep_interval` (10m). A configuration with a stray or misspelled key now refuses to start and names it. Every pull request needs an issue, and community pull requests target `dev`. Robot runs keep their workspaces under the run root they print.

### Fixed

- **Store and codec correctness.** The roaming example writes its correlation entry before the authorization moves on. `coatcheck` bounds the awaited store write by `store_timeout` (default `5s`). `codec_iso8583` decodes a fixed-length text field at the width the wire carried. `iso8583-tool` packs the reference spec nil-safe and reads fixed fields with their padding.
- **Scenario and enrollment delivery.** Activation pushes a scenario with global gears to every active Rack, and a spec imported while the Mixer runs goes out with the next scenario. A Rack with a new `state_dir` can enroll, and the Conductor routes to an `io_tcp` client. The Mixer's Hello throttle no longer grows without bound.
- **Bus, references and metrics.** The raw bus subscription path now records receive metrics. A fully qualified `urn:flux:<kind>:<name>:<tag>` reference now resolves. A Coat Check entry now carries its own TTL, so it expires without the daemon. Concurrent spec imports no longer lose a version.
- **Small hardening.** The registry repairs what a crash between two writes leaves behind. A duration that does not parse now refuses to start and names the field. `idgen.RandomSuffix` returns an error again instead of a placeholder.
## [v0.12.0] - 2026-09-28 {#v0120}

**Before upgrading.** Most of the changes below are self-resolving once
both sides run the new version, or a one-time config change. One is not:
it is permanent and needs a manual fix. Look for **"Permanent, needs a manual fix"** below and act on it first.

- **Correlation keys are joined unambiguously now, and `coatcheck restore` refuses more.** Coatcheck and conductor key parts used length-ambiguous joins that field bytes (PAN, Track2, binary PIN/MAC/EMV data) could themselves contain. Parts are now length-prefixed. Entries stored by an older version are unreachable, not lost, until their `coatcheck.ttl` passes. `on_missing` now defaults to `error`, not `forward`. Scenarios relying on the old default must set `on_missing: forward`. An unrecognized value is now an error too.
- **`io_tcp` framing and idleness changed.** Client mode now applies configured framing to outbound writes, while server mode framed already. The scanner buffer now fits the largest message the framing allows (up to ~1MB), not `bufio.Scanner`'s ~64KiB default. `idle_timeout` (default 60s) is now enforced. Genuinely idle long-lived connections need it raised or `0` to disable.
- **Conductor reply origins are validated.** The origin stamp must look like a peer identifier (letters, digits, `-`, `_`, up to 128 characters). It was built into a wire port name unvalidated from sender-controlled metadata. Meshes using other characters need renaming. `known_origins` is an opt-in allowlist. Rejections emit `invalid_origin` on the error port alongside existing `error.reason` values.
- **Management and heartbeat paths require secrets.** Every Mixer API route but `/api/v1/health` needs `Authorization: Bearer <api.auth_token>`, compared in constant time. Set `api.auth_token` first, or the Mixer will not start. The opt-out is `api.auth_disabled_dangerously = true`, with a warning on every start. Rack heartbeats authenticate against the registered secret and drop on mismatch. Upgrade Mixer and Racks together. A previous Rack sends no `secret` and is rejected until upgraded.
- **Rack identity is pinned and must be repaired by hand where empty.** Permanent, needs a manual fix: a registry row with an empty stored secret can no longer heartbeat or re-register. Upgrading the Rack does not fix it. An empty secret never matches, by design, on either side. Find affected rows with a direct query against the Mixer's registry store (`store.database_file`, `flux.duckdb` by default): `duckdb flux.duckdb "SELECT machine_id, name FROM registry WHERE type_id = 4 AND (secret IS NULL OR secret = '');"`. For each row returned, `admin racks remove <machine_id>` and let it re-enroll as a fresh Zero-Config identity. This version issues it a real secret on the way back.
- **The guaranteed lane is reliable now.** Activation purges only that Rack's own subjects, not the whole `flux-msg` stream. Messages are acked only after handler success. Failed handlers get up to 5 redeliveries before drop. Undecodable messages are terminated (`Term`), not acked. Teardown waits up to 5 seconds for the hot lane to drain. Neither retry count nor timeout is config-exposed. Emitting gears get `runtime.ErrLaneClosed` on mid-send teardown instead of bare `nil`. Multi-port emissions clone the message before setting `FluxID` and appending a hop. The clone covers `Path` only. OTel context is injected before serialization. `bus.Handler` now returns `error`. `NatsBus.Purge` now takes a `subject string`.
- **Timeouts, environment, CLI, IDs and transport defaults changed.** A `0s` or negative Rack timeout or interval now falls back to its documented default. This covers `snake.connect_timeout`, `snake.reconnect_wait`, `rack.enrollment_timeout`, `rack.enrollment_interval`, `rack.heartbeat_interval` and `snake.inactive_threshold`. Genuine typos now fail loudly. `snake.initial_retry_wait`, `snake.initial_retry_attempts`, `snake.offline_start_timeout`, `snake.offline_retry_interval` and `rack.lane_send_timeout` are unchanged. Mixer env mapping now handles multi-word fields like `FLUXRIG_SNAKE_STREAM_MAX_BYTES`. Rack mapping handles `FLUXRIG_TELEMETRY_*`. List-valued `stream_subjects` from env now split on commas. `fluxrig admin racks remove/suspend/activate/shutdown` now prompt. Scripts must pass `--force` (`-f`). Pre-enrollment entity IDs keep `uuid.NewV7` random bytes in the machine-hint region instead of Nil zero-fill. `idgen.IDGenerator.NewEntityID` now panics if `uuid.NewV7` fails. `NextEntityID` inherits it. The Snake now refuses plaintext connections once TLS certs exist unless `snake.allow_non_tls` is set.

### Added

- Secrets are never serialized and are compared safely. `Secret`, `BootstrapSecret` and `AuthToken` carry `json:"-"` and `cbor:"-"` in registry and config structs. All comparisons (API token, bootstrap, heartbeat) go through one constant-time helper (`security.SecretsEqual`).

### Fixed

- **Coatcheck TTLs and tag lookup.** The per-message TTL override (`Metadata["coatcheck.ttl"]`) applies regardless of `include_values`. The override always reaches the daemon's stored partial clone. Coatcheck entries expire by their own resolved TTL (override, else `default_ttl`, capped at `max_ttl`), not by bucket `max_ttl`. `iso8583.unknown_tags` resolves through `Get("iso8583.unknown_tags")` and coatcheck `key_fields`/`value_fields`.
- **Telemetry and storage.** Deferred telemetry dials carry the main dial's TLS posture (`insecure_skip_verify`). A bad telemetry row no longer aborts its batch. Nil-entity metrics are logged, not silently dropped. `pkg/store/duckdb` `Migrate()` is safe concurrently in-process and cross-process. `FlushTelemetry`/`FlushArchiverBuffer` use bound parameters, not formatted SQL. Concurrent spec imports take `index.lock` on `index.json`, merge into on-disk `index.json` and replace it atomically.
- **Provisioning and activation answers.** Mixer-provisioned KV buckets (currently only `wasm_catalog`) honor `snake.kv_max_bytes`, `snake.kv_max_value_size` and `snake.kv_ttl` (defaults 1 GiB / 1 MiB / no expiry). `archiver_buffer` now flushes to Parquet under `<data_dir>/messages/`. Old unflushed rows appear once on first start. Scenario activation with no target Rack now answers `202 Accepted`, not `500`.
- **Small hardening.** `io_tcp` accepts the largest message its framing allows instead of failing past 64 KiB. A fresh registration issues a unique random secret, and the enrollment reply topic is sanitized. An undecodable message on the bus is explicitly terminated. OTel trace context is injected before serialization. A standalone security regression suite covers auth and secret redaction, and mTLS client-cert verification gets config surface (`snake.tls_ca_file`, `snake.tls_verify`).
## [v0.11.0] - 2026-09-24 {#v0110}

**Before upgrading.** Four changes alter what a running deployment does, and one
cannot be undone by installing the old binary.

- **The Mixer's message store is encrypted on the first start of this version, and
  an older Mixer cannot read it.** Copy the `snake` directory of the Mixer's store
  before the first start if you may need to go back. The key is derived from
  `cluster.key`: replacing that file makes the store unreadable, unless you first
  print the derived key with `fluxrig keys store-key` and keep it as
  `snake.store_old_key_file`. To use a key of your own, set `snake.store_key_file`.
- **The bus now keeps a message for 24 hours and a stream up to 1 GiB**
  (`snake.stream_max_age`, `snake.stream_max_bytes`). It had no limit. Raise them if
  a consumer needs older messages.
- **A wire inside one Rack is delivered through memory, at most once.** A message
  still queued when the Rack process ends is lost, where the bus stored it. Ask for
  `lane: "guaranteed"` on a wire that needs the message stored. An emission that no
  wire consumes is no longer published to the bus, so anything outside the scenario
  that listened for it on the bus stops receiving it.
- **The `io_tcp` server gear and the Bento input gear no longer write the payload
  of a message to the log at INFO.** A procedure that read card data or payloads
  from those logs stops finding them. TRACE writes it with card numbers masked.
- **A message the `io_tcp` server gear cannot route unambiguously is now refused
  instead of guessed at or silently queued.** A message naming a `conn.id` whose
  connection has disconnected used to be queued for whoever connected next, which
  could hand it to the wrong client. It now returns an error. A message naming no
  `conn.id` while several connections are active used to go to "the first" one,
  arbitrarily. It now returns an error too. A message naming none with exactly one
  connection active, or none at all, is unaffected.
- **`Activate` now fails when a scenario's deploy pins reach no Rack at all**, not
  only when one names a Rack that was never enrolled. A `deploy` pin not listed
  under the scenario's own `racks:` section used to compute zero push targets and
  report success anyway, while the scenario stays the Mixer's active one either
  way, and a Rack that enrolls afterwards still receives it.
- **The simulator control endpoints (`POST /api/v1/control/sim/{start,stop,rate,reset}`)
  now answer 503, naming the gear, when nothing acknowledges the command**, instead
  of 200 as soon as NATS accepted the publish. `api.control_confirm_timeout`
  (default `2s`) bounds how long it waits for a gear acknowledgement.

### Added
- **Wires have a lane.** A wire says `lane: "hot"` or `lane: "guaranteed"`. A hot wire inside one Rack goes through memory, delivered at most once and in order. Nothing on a hot wire is stored or reaches the bus. A guaranteed wire goes over the bus, which stores each message before the gear is told it was accepted. A wire naming no lane is hot when both gears run on one Rack and guaranteed between Racks. A hot wire between Racks is rejected at import. A card number on a hot wire is never written to the Mixer's disk. An emission that no wire consumes is dropped instead of published to the bus. `rack.lane_queue_size` (1024) and `rack.lane_send_timeout` (5s) bound each hot wire. A graceful stop delivers what is queued.
- **The Mixer encrypts its message store at rest.** It is on by default, with a key derived from the cluster key or a key file the operator provides (`snake.store_encryption`, `store_cipher`, `store_key_file`, `store_old_key_file`). It covers every message, stream and key-value bucket of the bus. An existing store is converted on the first start with no message lost. A store that was encrypted does not open without its key. `fluxrig keys store-key` prints the derived key for a rotation. The copy of the store directory or a backup no longer shows a message. The Mixer, and a client of the bus, still see clear data. `snake.stream_max_age` (24h) and `snake.stream_max_bytes` (1 GiB) bound the streams of the bus, which had no limit.
- **A Rack starts without the Mixer.** It keeps its own copy of the last scenario it applied (`base.scenario_file`, `scenario.flux` beside its passport, mode `0600`. Empty keeps no copy). With a Passport and a saved scenario whose wires all stay inside the Rack, it runs the scenario on its own and serves traffic. When the Mixer returns, the Rack joins it without stopping the gears. A client that was connected stays connected. Scenarios that use the bus wait for the bus, whole, saying so in the log. Until the Rack is bound, the control plane carries commands in memory between the gears of the Rack. Once joined, it also carries the Mixer's commands to gears that were already running. A Manager can change the bus under its running gears. A Rack with a passport gives the bus `snake.offline_start_timeout` (3s by default) and then runs offline, instead of waiting out the whole retry schedule (about 37 seconds). `0s` restores the unbounded retry. It probes the bus every `snake.offline_retry_interval` (5s by default) and goes online when the bus answers. `0s` turns the probe off. A Rack without a passport keeps the full `snake.initial_retry_*` schedule.
- `gears.RegisterExtension` lets a module outside this repository add gears to the gear factory. The engine never imports that module. The Mixer command line moved to `cmd/fluxrig-mixer/mixercmd`. The Robot runner takes a suite directory given as an absolute path. `FLUXRIG_BIN_DIR` points the suites at another set of binaries. The e2e helpers (`test/e2e/utils/e2e_utils.sh`) honor `FLUXRIG_BIN_DIR`. The `io_tcp` server gear and the Bento input gear no longer write the payload of each message to the log at INFO. No gear writes it at DEBUG. At TRACE, card numbers written as digits keep their first six and last four digits. `io_tcp` gains `max_buffered_messages` (default `1000`). It caps outbound messages queued when nothing is connected, or a message names no `conn.id`. The oldest is dropped past the cap, now counted on `flux.gear.messages_dropped`. `api.control_confirm_timeout` (default `2s`) bounds how long a simulator control command waits for a gear acknowledgement.

### Fixed
- The `io_tcp` server gear's outbound buffer now delivers its whole backlog to a newly-connected client, in the order it was queued. A write failure partway through requeues what was not sent instead of losing it. The hot lane now delivers to every subscriber even when one subscriber's queue is full or stuck. `Unsubscribe` on a hot-lane subscription gives up after a bounded wait and logs, instead of blocking forever. The `io_tcp` client with `read_responses: false` now notices a peer close or reset and reconnects.
- Activating a scenario that deploys to a Rack that is not enrolled and active answers HTTP 409 with the Rack's name, where it answered 500. The scenario stays imported, and activates once the Rack enrolls. Any other activation failure remains a 500. Deploy targets naming a Rack **group** now get a distinct error ("cannot be matched against active Racks yet"). Mixer startup with a pinned scenario no longer logs a false "Failed to activate startup scenario" warning on a normal cold start.
- The spec loader reads `format.layout` of a date or time field (`MMDD`, `hhmmss`, `MMDDhhmmss`, `YYMM`). The `codec_iso8583` decoder nil-pointer panics on composite fields are guarded: nil guards on `GetField()`, `GetSubfields()`, `Bitmap()` and subfields, plus per-subfield panic recovery. A panic anywhere in `decode()` after `Unpack` succeeded is now an error instead of a successful, empty decode. `coatcheck` restoring a vaulted field into a message whose nested data crossed the bus now writes the merged value back onto the live message. `iso8583-tool decode` recovers around `Unpack` and reports a clean error. The data race on `RegisterEntity`'s read of `autoAdopt` is fixed.
## [v0.10.0] - 2026-09-07 {#v0100}

The semantic layer stops being documentation: a spec could state its rules and
nothing applied them.

**Before upgrading.** Two changes refuse specs that used to load, and both are
about a spec declaring what it is. Every spec must carry `spec.id` and
`spec.version`, and every spec must carry a `wire` block saying where its wire
layer comes from. A spec missing either is refused at boot, with a message naming
it, never per transaction. Every spec shipped in this repository is already in
that shape. Both entries under **Changed** say what one that is not needs. New
behaviour is off by default: `validation` starts at `off`, so a message accepted
yesterday is not rejected today because the code was upgraded.

### Added

- **The spec's rules can be enforced on traffic.** `codec_iso8583` gains `validation`: `off` (default), `warn` or `enforce`. Per-MTI field usage, the conditions that decide whether a rule applies, closed value sets and cross-field `checks` are answered against every message the codec decodes or encodes. A rejection follows `on_error`, exactly as a decode failure does. Violations travel on the message as `codec.violations` and are counted on `flux.iso8583.violations` by severity, kind and MTI.
  - The default is `off` deliberately: a message accepted yesterday must not be rejected today because the code was upgraded. `warn` is how you find out whether your spec matches your traffic before enforcing it.
- **A spec can state when a rule applies, and what a message must satisfy.** Fields carry a per-MTI matrix (`usage`, `when`, `values_ref`) and a spec carries `checks`, written in a total, side-effect-free expression language over the message being validated.
  - A `check` carries a severity: `reject` fails the message, `warn` records it and lets it through, which is what makes a rule deployable to a live fleet before it is enforced on one.
  - An element compares the way its `format.kind` says it does. `amount`, `date`, `time`, `datetime` and the new `numeric` kind compare as numbers on every operator, so a rule can write `field(4) == 1000` rather than the element's own zero padding. Every other kind compares as the characters it carries, which is what a response code needs: `"00"` is not `"0"`. `pan` is deliberately excluded, because a leading zero makes it a different card.
- **`fluxrig spec doc` renders the protocol reference from the spec.** The Mixer serves it too, at `GET /api/v1/specs/{name}/{tag}/doc`, and every entry in the spec listing carries the path to its own. Markdown for a repository or a docs site, HTML for a page that is read, printed or mailed. The HTML is self-contained: no scripts, stylesheets or fonts are fetched, so it opens offline. `--scope public` omits every field marked `scope: private` and states how many it withheld. `--scope complete` is the internal view. The per-message tables are derived on every render from the rules stored on the fields, so the two cannot drift.
- **`format.kind: numeric`.** A value that is a number rather than a code (a trace number, a sequence, a count), which had no way to be declared.
- **A stored spec's versions can be listed.** `fluxrig spec history <name>` and `GET /api/v1/specs/{name}` return every version of one spec, newest first by version rather than by arrival. `fluxrig spec list` and the `/specs` listing now carry when each version was filed, its size, the document's title and which version `latest` reaches. `--json` on both.

### Changed

- **BREAKING: a spec declares where its wire layer comes from.** Every spec now carries a `wire` block: `source` names a Moov base (`moov:<name>`) or a wire document beside the spec, `fields` states what the dialect changes, and each is valid alone. Specs in the legacy vocabulary (`meta:` with a top-level `fields:` fusing both layers, `llvar_n`-style type tokens) no longer load. Every spec shipped in this repository is already in the new shape. The [SDL reference](https://fluxrig.org/docs/reference/protocol/iso8583) describes what a spec that is not needs.
- **BREAKING: a spec must declare `spec.id` and `spec.version`.** The schema has required them all along and the loader never read them, so a spec with no version at all loaded clean and its traffic carried a content hash that says which *file* ran and not which *contract*. A spec missing either is now refused at load: at boot, with a message naming the spec, never per transaction. Every spec shipped in this repository already declares both. A spec that does not needs the two fields added before upgrading.
- **`codec_iso8583` manifest: `on_error` is documented as defaulting to `drop`.** It has always defaulted to `drop`. The manifest said `reject`, so an operator reading the published contract configured for one behaviour and got the other.

### Fixed

- **`unknown_tags: drop` rejected instead of dropping.** The policy documented three behaviours and implemented two: anything that was not `preserve` took the same branch, so a spec asking to drop an unknown TLV tag had the whole message rejected, which is the opposite of what it asked for.
- **`VerifyConnectivity` could report convergence on a cancelled context.** The bus delivers to its handlers without consulting the caller's context, so a probe could land after cancellation and Go picked at random between the two ready cases. A caller shutting down was told the telemetry plane is ready.

## [v0.9.0] - 2026-09-03 {#v090}

### Added

- **`coatcheck`: `key_normalize`.** Key field values are canonicalized before they are joined, so the two sides of an exchange agree on a key even when they render the same value differently. `trim` (default) removes surrounding whitespace. `numeric` also drops leading zeros, for fixed-width fields decoded against specs that declare different widths.
- **`coatcheck`: `await_store`.** A store can forward the message without waiting for the write. The default stays blocking, which is right when the reply depends on the entry. Set it false when the entry only enriches a record and holding a message for a control-plane write costs more than losing one.
- **`codec_iso8583`: `iso8583.mti_class`.** A decode now also exposes the leading MTI digits, which a request and its reply share. Correlation keys can be scoped by message class, so an authorization and a reversal reusing a trace number are no longer indistinguishable.
- **Scenarios can name what a diagram cannot derive.** A Rack's `role` label reaches its description, and two gear labels, `peer` and `peer_played_by`, say who is on the far side of a socket and whether anything is standing in for it.
- **`iso8583-tool`: `-scheme-move`.** The host simulator can report a request field back in another, so a host receiving a private field can show which value arrived. It reports into a different field deliberately, and pads to the destination's declared width.
- **Enriching an authorization from outside the message.** A [use case](use_cases/mobile_network_signals.md) on the GSMA Open Gateway APIs in payments, and a [tutorial](tutorials/roaming_enrichment.md) building one end to end: an operator call under a hard deadline, four named reasons for having no signal, and the degradation paths, all as configuration.

### Fixed

- **Nested field paths silently stopped resolving after a bus hop.** `GetValue` descended only into `map[string]any`, but CBOR decodes a nested object as `map[any]any`. A correlation key built from an ISO 8583 field therefore worked in a single-gear pipeline and returned "field missing" in any real deployment, with nothing logged.
- **The `bento` gear injected a memory buffer over a config that declared its own input.** A buffer acknowledges the input before the pipeline has produced anything, so a synchronous responder answered with an empty body and no error anywhere. The injection now happens only when the gear supplies the input itself.
- **A `bento` gear in a relay path dropped the wire bytes.** `RawPayload` survived only when the structured view was empty, so any gear that merely read fields destroyed the payload a downstream io gear had to write. It now travels across the bridge.
- **`fluxrig scenario viz` drew both ends of one socket as strangers.** Every I/O gear produced its own external box, so a client and the server it dials appeared as two unrelated outsiders. When both ends are in the scenario they are now one relationship.

## [v0.8.0] - 2026-08-24 {#v080}

The EMV release: fluxrig parses BER-TLV composite fields, and carries the tags it does not model through untouched.

### Added
- **BER-TLV composite parsing**: a field declared `structure: tlv`, such as ICC data in DE 55, is parsed into its EMV tags. Tags the spec does not declare are retained rather than discarded and re-emitted on encode, which is what forwarding to a scheme depends on, and are exposed to downstream gears under `iso8583.unknown_tags`. Validated by a round trip across a serialization boundary and by a Robot suite against a running Rack.
  - Tag order is canonical rather than preserved: tags are re-emitted sorted, so every value survives but the byte layout of a field may differ from the one that arrived.

### Changed
- **Binary field values cross the bus as bytes**: a field whose value is not valid UTF-8, such as chip data, PIN blocks or MACs, is placed on the `fluxMsg` as bytes rather than as a string, including when reached through an `alias` or as a composite subfield. Gears and pipelines reading such a field now receive `[]byte` where they received a `string`. Serialization requires it: a Go string holding binary is not valid CBOR text, so a spec declaring a binary field previously lost the message at the first rack boundary.

### Fixed
- **The bus no longer drops undecodable messages silently**: a message that cannot be decoded is logged with its subject and the reason, instead of being discarded without trace.


## [v0.7.1] - 2026-08-10 {#v071}

### Fixed
- **ISO 8583 TLV length hardening**: a crafted BER-TLV long-form length in a composite field (for example ICC data in DE 55) could wrap to a negative value, bypass the bounds check and crash the codec while skipping the unknown tag. Length decoding now rejects unsupported long forms, out-of-range values, invalid BCD length bytes and non-numeric ASCII lengths, so malformed input is reported as an error instead of failing the message.


## [v0.7.0] - 2026-08-01 {#v070}

The payment-switch release: the **Conductor** transaction switch, a manifest system that makes every gear self-describing, and native TLS on the ISO 8583 I/O path.

### Added
- **Conductor gear (transaction switch)**: routes each request across a destination tree of strategy nodes (`failover`, `round_robin`, `least_loaded`) whose leaves are output ports. It correlates the reply under a ticket. It surfaces timeouts on a dedicated `error` port. Availability sensing binds each local destination to its uplink link-state. The ticket store behind the reply matching is local by default, with per-ticket TTLs and idempotent redemption. A request can exit one Conductor and its reply return through another, routed by an in-band origin stamp. Validated end-to-end by the `payment-switch` e2e and the Conductor stress and chaos Robot suites.
- **Gear manifests**: every gear publishes a manifest (identity, ports, config JSON Schema, terminus). The runtime validates a gear's config against its schema at activation. The Mixer API serves the manifest catalog. `fluxrig gears doc` generates the gear reference documentation from it.
- **Named multi-port gear I/O**: gears declare multiple named input/output ports. The Bento gear honors every declared output port and fails loudly on an ambiguous multi-output config. Native TLS / mTLS on `io_iso8583`. Connection link-state signals (`conn.up` / `conn.down`) on the control plane drive Conductor availability sensing.
- **`fluxrig scenario viz`**: generates an interactive LikeC4 topology model (zones, racks, gears, sockets, the Snake) from a scenario file. `-tags nobento` compiles a Rack without the Bento gear for minimal-footprint deployments.

### Changed
- **Port addressing**: port names are dot-free and wires address the fully-qualified `rack.gear.port`, so a wire endpoint is unambiguous across a multi-rack topology.

### Fixed
- **Reply-correlation timeout under load**: JetStream deduplication is now keyed per subject. Distinct requests no longer collide on the dedup key. Panics on the gear `emit` path are recovered and nil emits dropped. Correlation, match, and park fields resolve as dotted paths (e.g. `iso8583.field.11`) consistently.
- **Loud topology validation**: scenario topology inconsistencies now fail at load instead of surfacing later as runtime errors. The `io_tcp` and `bento` config schemas declare every field the gears actually accept.
## Phase 3: open & flexible logic

| Version | Date | Status | Summary |
| :--- | :--- | :--- | :--- |
| [v0.6.1](#v061) | 2026-07-20 | Delivered | Wasm runtime, supply chain security, polyglot gears |
| [v0.6.0](#v060) | 2026-06-06 | Delivered | Release metadata only, no code changes |
| [v0.5.0](#v050) | 2026-05-07 | Delivered | Sovereign identity (UUID v7) & telemetry hardening |
| [v0.4.5](#v045) | 2026-04-29 | Delivered | Documentation Hardening & Zero-Config |
| [v0.4.4](#v044) | 2026-04-23 | Delivered | Logic Extensibility & Secure Enrollment |
| [v0.4.3](#v043) | 2026-02-19 | Delivered | Operational Resilience & NATS V2 |
| [v0.4.2](#v042) | 2026-02-15 | Delivered | Spec Management & E2E Automation |
| [v0.4.1](#v041) | 2026-02-09 | Delivered | Stateless Context & I/O Decoupling |
| [v0.4.0](#v040) | 2026-02-01 | Delivered | ISO8583 Native Gear & Telemetry QoS |
| [v0.3.0](#v030) | 2026-01-08 | Delivered | Bento Integration & Load Testing |

## [v0.6.1] - 2026-07-20 {#v061}
### Added
- **Wazero Integration**: Implemented a secure, native Wasm execution environment using `wazero`.
- **Wasm Supply Chain Security**: Embedded Ed25519 signatures within `.wasm` modules with Mixer-level trust roots and countersignature enforcement prior to Rack execution.
- **Dynamic Catalog Distribution**: Added NATS Snake hot-loading for edge distribution of Wasm logic.
- **PKI & Catalog CLI**: Introduced `fluxrig keys gen-cluster`, `fluxrig wasm sign`, and `fluxrig wasm import` commands.
- **Path Sanitization**: Added `pkg/utils/path` to centralize traversal-safe path handling.

## [v0.6.0] - 2026-06-06 {#v060}
### Changed
- Release metadata only. This tag contains no source changes relative to `v0.5.0`. The Wasm work intended for it was not merged and shipped in `v0.6.1` instead.

## [v0.5.0] - 2026-05-07 {#v050}
### Changed
- **Sovereign Identity Plane (v0.5.0 Foundation)**: Migrated the entire platform identity system to **128-bit UUID v7 (RFC 9562)**. This enhances entropy, ensures global uniqueness without centralized coordination, and provides time-ordered sequence integrity for high-performance storage indexes.
- **Deduplication Logic**: Updated NATS JetStream deduplication to utilize 128-bit identifiers, ensuring consistent exactly-once delivery across complex telemetry pipelines.
- **Telemetry Hardening**: Standardized the dotted metric naming schema (e.g., `flux.gear.messages_in`) across OTel, Prometheus, and DuckDB.
- **Directional Monitoring**: Split unified I/O counters into distinct Inbound and Outbound channels for precise protocol translation metrics.
- **Resource Guardrails**: Implemented mandatory `MaxHops` (64) and `MaxPayloadSize` (2MB) validation in `fluxmsg` to prevent bus exhaustion and "poison pill" scenarios.
- **Concurrency Resilience**: Integrated global `PanicMiddleware` to ensure Rack stability during individual Gear failures and hardened mutex locking for atomic hot-reloads.
- **Mixer Reliability**: Replaced fragile telemetry discovery with a robust recursive traversal engine, ensuring full visibility of historical Parquet data via the API.
- **Security Hardening (CodeQL Certification)**:
    - Fixed high-severity path traversal in scenario management by implementing robust name sanitization.
    - Hardened TLS configuration in the `snake` server with CA-based client verification support.
    - Resolved integer overflow/truncation risks in telemetry ingestion and ISO8583 codecs.
    - Upgraded core dependencies (NATS Server v2.14, NATS Go v1.52) to address multiple upstream vulnerabilities.

> [!CAUTION]
> **DESTRUCTIVE CHANGE**: This migration is a hard architectural break.
> - **Storage**: Existing DuckDB databases (V3 and below) and cached `.flux` state files are incompatible with this version.
> - **API**: REST handlers and NATS topics have transitioned from decimal integer IDs to standard UUID string representations.

## [v0.4.5] - 2026-04-29 {#v045}
### Added
- **Zero-Config Getting Started**: Global Gears (a gear with no `deploy` target runs on every connected Rack), enabling scenarios that work without knowing Rack names in advance.

## [v0.4.4] - 2026-04-23 {#v044}
### Added
- **Enrollment Architecture**: Implemented configuration-driven rack adoption with secure nonce-based passports.
- **CBOR Migration**: Transitioned internal wire-format to deterministic CBOR for binary stability.
- **Data-Plane Integrity**: Enforced technical UTF-8 validation and hex-encoded binary metadata handling.
- **IO Stabilization**: Implemented robust connection polling and rate-limited background WAL replay.

## [v0.4.3] - 2026-02-19 {#v043}
### Added
- **Documentation Website**: Docusaurus-based documentation site with diagram support and full-text search.

## [v0.4.2] - 2026-02-15 {#v042}
### Added
- **Spec & Scenario Manager**: CAS-backed spec/scenario management with CLI (`fluxrig spec`, `fluxrig scenario`) and API integration.
- **E2E Test Suite**: Comprehensive test runner for spec lifecycle, API scenarios, and concurrent access.

## [v0.4.1] - 2026-02-09 {#v041}
### Added
- **Coat Check Pattern**: Implemented architectural pattern to handle "Detached State" during connection handovers.
- **Bus KV**: Implemented the `Bus.KV()` key-value interface with a NATS backend, backing the Coat Check ticket store.

### Changed
- **IO Refactor**: Decoupled TCP connection management from protocol logic.
- **Gear Rename**: `simple_tcp` → `io_tcp` (renamed as part of the IO refactor above).

## [v0.4.0] - 2026-02-01 {#v040}
### Added
- **ISO8583 Native Gear (Alpha)**: First release of the high-performance payment switch gear.
- **Telemetry Governor**: Introduced QoS constraints for telemetry ingress to protect business traffic.

## [v0.3.0] - 2026-01-08 {#v030}
### Added
- **Bento Integration**: Native support for the `warpstreamlabs/bento` ecosystem, enabling the Bento connector ecosystem. The standard binary ships the Pure Logic and Local I/O sets. Institutional connectors (Kafka, SQL, AWS) require a custom build.
- **Load Testing Suite**: Integrated `e2e_load` capabilities for stress testing.

## Phase 2: core runtime

| Version | Date | Status | Summary |
| :--- | :--- | :--- | :--- |
| [v0.2.0](#v020) | 2026-01-05 | Delivered | Observability Stack & TLS Foundations |

## [v0.2.0] - 2026-01-05 {#v020}
### Added
- **Observability Stack**: Full OTel integration (Metrics, Traces) with DuckDB backend.
- **Configuration V2**: Unified TOML-based configuration schema.
- **TLS Support**: Enabled mutual TLS for internal bus and HTTPS for management API.

## Phase 1: architecture & foundation

| Version | Date | Status | Summary |
| :--- | :--- | :--- | :--- |
| [v0.1.0](#v010) | 2025-12-27 | Delivered | Initial engine architecture and Snake Protocol |

## [v0.1.0] - 2025-12-27 {#v010}
### Added
- **Foundation**: Initial release of the 4-Repo Architecture.
- **Snake Protocol**: Secure tunneling implementation for Rack-to-Mixer connectivity.
- **FluxMsg**: Canonical JSON schema for inter-gear communication.

[Unreleased]: https://github.com/jaab-tech/fluxrig/compare/v0.22.0...HEAD
[v0.22.0]: https://github.com/jaab-tech/fluxrig/releases/tag/v0.22.0
[v0.21.0]: https://github.com/jaab-tech/fluxrig/releases/tag/v0.21.0
[v0.20.3]: https://github.com/jaab-tech/fluxrig/releases/tag/v0.20.3
[v0.20.2]: https://github.com/jaab-tech/fluxrig/releases/tag/v0.20.2
[v0.20.1]: https://github.com/jaab-tech/fluxrig/releases/tag/v0.20.1
[v0.20.0]: https://github.com/jaab-tech/fluxrig/releases/tag/v0.20.0
[v0.19.1]: https://github.com/jaab-tech/fluxrig/releases/tag/v0.19.1
[v0.19.0]: https://github.com/jaab-tech/fluxrig/releases/tag/v0.19.0
[v0.18.0]: https://github.com/jaab-tech/fluxrig/releases/tag/v0.18.0
[v0.17.1]: https://github.com/jaab-tech/fluxrig/releases/tag/v0.17.1
[v0.17.0]: https://github.com/jaab-tech/fluxrig/releases/tag/v0.17.0
[v0.16.0]: https://github.com/jaab-tech/fluxrig/releases/tag/v0.16.0
[v0.15.1]: https://github.com/jaab-tech/fluxrig/releases/tag/v0.15.1
[v0.15.0]: https://github.com/jaab-tech/fluxrig/releases/tag/v0.15.0
[v0.14.0]: https://github.com/jaab-tech/fluxrig/releases/tag/v0.14.0
[v0.13.1]: https://github.com/jaab-tech/fluxrig/releases/tag/v0.13.1
[v0.13.0]: https://github.com/jaab-tech/fluxrig/releases/tag/v0.13.0
[v0.12.0]: https://github.com/jaab-tech/fluxrig/releases/tag/v0.12.0
[v0.7.0]: https://github.com/jaab-tech/fluxrig/releases/tag/v0.7.0
[v0.6.1]: https://github.com/jaab-tech/fluxrig/releases/tag/v0.6.1
[v0.6.0]: https://github.com/jaab-tech/fluxrig/releases/tag/v0.6.0
[v0.5.0]: https://github.com/jaab-tech/fluxrig/releases/tag/v0.5.0
[v0.4.5]: https://github.com/jaab-tech/fluxrig/releases/tag/v0.4.5
[v0.4.4]: https://github.com/jaab-tech/fluxrig/releases/tag/v0.4.4
[v0.4.3]: https://github.com/jaab-tech/fluxrig/releases/tag/v0.4.3
[v0.4.2]: https://github.com/jaab-tech/fluxrig/releases/tag/v0.4.2
[v0.4.1]: https://github.com/jaab-tech/fluxrig/releases/tag/v0.4.1
[v0.4.0]: https://github.com/jaab-tech/fluxrig/releases/tag/v0.4.0
[v0.3.0]: https://github.com/jaab-tech/fluxrig/releases/tag/v0.3.0
[v0.2.0]: https://github.com/jaab-tech/fluxrig/releases/tag/v0.2.0
[v0.1.0]: https://github.com/jaab-tech/fluxrig/releases/tag/v0.1.0
