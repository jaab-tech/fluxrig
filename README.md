<!-- Copyright (c) 2025-2026 JAAB Tech SAS, Uruguay All Rights Reserved -->
<!-- See https://jaab.tech -->

# fluxrig

<p align="center">
  <a href="https://fluxrig.org">
    <img src="https://fluxrig.org/assets/fluxrig_logo.svg" alt="fluxrig logo" width="600">
  </a>
</p>

<p align="center">
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-Apache%202.0-blue.svg" alt="License"></a>
  <img src="https://img.shields.io/badge/Go-1.26+-00ADD8?logo=go&logoColor=white" alt="Go version">
  <a href="https://fluxrig.org/docs/changelog"><img src="https://img.shields.io/github/v/tag/jaab-tech/fluxrig?label=version&color=green" alt="Version"></a>
</p>

**Chain the blocks. Orchestrate the flow.**

fluxrig builds protocol flows from blocks that each do one job. One YAML file
chains them, and a control plane orchestrates the chains across your sites over
NATS JetStream. Payments come first, it is already useful for other protocols,
and Robot Framework tests it. Apache 2.0, written in Go.

**See it running.** [demo.fluxrig.org](https://demo.fluxrig.org) turns each new
Bitcoin transaction into ISO 8583 messages that a switch and an issuer exchange.
You read the topology, the traffic, every decoded message, the scenario and the
specs in fluxrig Studio, which is part of
[fluxrig-ent](https://github.com/jaab-tech/fluxrig-ent). The demo only reads, and
you sign in with Google or a link by email. The
[showcase tutorial](https://fluxrig.org/docs/tutorials/showcase) walks through it.

## A flow is a chain of blocks

Each block does one job. Chain blocks in YAML to build a flow, and swap a block to
change it, with no code to write. Payments come first: these three chains ship as
example files, each with a tutorial that walks through it:

| Flow | The chain | Example |
|:--|:--|:--|
| [A card payment switch](https://fluxrig.org/docs/tutorials/payment-switch-conductor) | terminals in → decode ISO 8583 → route by BIN → encode → out to a scheme | [`payment_switch_two_regions.yaml`](examples/scenarios/payment_switch_two_regions.yaml) |
| [A bill payment from a terminal onto a real-time rail](https://fluxrig.org/docs/tutorials/iso8583_iso20022_bridge) | terminals in → decode ISO 8583 → translate → encode pacs.008 → out to the rail | [`billpay_rtp.yaml`](examples/scenarios/billpay_rtp.yaml) |
| [An authorization enriched with a network signal](https://fluxrig.org/docs/tutorials/roaming-enrichment) | scheme in → decode ISO 8583 → ask the operator over HTTP → keep context for the reply → out to the authorizer | [`roaming_enrichment.yaml`](examples/scenarios/roaming_enrichment.yaml) |

### Already useful beyond payments

Only the ISO 8583 and ISO 20022 blocks are about payments. Everything else works the same for any traffic: orchestration across sites, persisted wires, telemetry, the audit trail, failover and the Robot Framework suites.

- [Bento](https://warpstreamlabs.github.io/bento/) connects HTTP clients and servers, WebSocket, TCP, UDP and Unix sockets, files and CSV, with Bloblang to map and transform. Plain TCP with delimiters and your own decoding in WebAssembly cover the rest.
- Every message travels between blocks in one envelope encoded in CBOR, whatever protocol it arrived in, so a chain mixes protocols freely.
- A node sits today behind what already terminates other protocols: an [IoT](https://fluxrig.org/docs/use_cases/iot) network server or an [industrial](https://fluxrig.org/docs/use_cases/industrial) gateway that publishes over TCP, HTTP or WebSocket, a webhook, an internal API. The [quickstart](https://fluxrig.org/docs/tutorials/quickstart) runs a flow with no payment in it. Direct Modbus, LoRaWAN and Zigbee gears are on the [roadmap](https://fluxrig.org/docs/reference/gears/overview#roadmap).

## Orchestrated from one place

One YAML file places every chain on the node that runs it:

- The control plane keeps the file and sends each node the chains it runs.
- Change the file and the running nodes start and stop blocks to match it.
- Telemetry from every block comes back to the control plane.
- While the control plane is away, a node keeps running the chains that need nothing outside it.
- Wires between nodes need the bus. Run your own NATS cluster and several control planes, and no single one of them is needed.

<p align="center">
  <a href="https://fluxrig.org/docs/tutorials/payment-switch-conductor">
    <img src=".github/readme/payment_switch_topology.png" alt="Topology of a payment switch in two regions, generated from its scenario by fluxrig scenario viz" width="900">
  </a>
  <br>
  <em>A payment switch with one edge node in each of two regions and the control plane in green, drawn by <code>fluxrig scenario viz</code> from its YAML file.</em>
</p>

In the code and the docs, a block is a **Gear**, an edge node is a **Rack**, the
control plane is the **Mixer**, and the YAML file is a **scenario**.

## What ships today

| Gear (`type:` in a scenario) | What it does | Read more |
|:--|:--|:--|
| `io_iso8583`, `codec_iso8583` | ISO 8583 over TCP with length-prefixed framing, parsed by a spec file: a new dialect is a YAML file, not a code change | [Gears](https://fluxrig.org/docs/reference/gears/overview) |
| `codec_iso20022`, `translate` | An ISO 8583 financial request becomes a `pacs.008` credit transfer, and the `pacs.002` status becomes an ISO 8583 response | [Bridge ISO 8583 and ISO 20022](https://fluxrig.org/docs/tutorials/iso8583_iso20022_bridge) |
| `conductor` | Routes each request by its fields, a BIN for example, and returns every reply to the connection that sent it | [Build a payment switch](https://fluxrig.org/docs/tutorials/payment-switch-conductor) |
| `coatcheck` | Parks values on the request path and restores the same values on the reply, in a NATS key-value bucket any Rack can read | [Coat check](https://fluxrig.org/docs/reference/gears/coatcheck) |
| `io_tcp`, `bento` | Delimited TCP, and Bento for HTTP, WebSocket, sockets, files and CSV | [Gears](https://fluxrig.org/docs/reference/gears/overview) |
| `wasm` | Your own logic in WebAssembly, as a filter | [A gear in Zig](https://fluxrig.org/docs/tutorials/building_wasm_gears_zig) |
| `observer` (experimental) | Watches requests and replies pass, unchanged, and measures the round trip | [Observer](https://fluxrig.org/docs/reference/gears/observer) |

The platform around the gears:

- **Audit trail** (optional): the Mixer records control-plane changes and test evidence in signed, hash-chained seals that a reader can verify. [Audit trail](https://fluxrig.org/docs/reference/platform/audit-trail).
- **Several Mixers**: a write lease picks the Mixer that writes, and another takes over when it stops. [Verify failover in a lab](https://fluxrig.org/docs/tutorials/ha-failover-lab).
- **Telemetry**: OpenTelemetry is built into both binaries, with no sidecar.

## Built on NATS

NATS JetStream is the base everything else stands on:

- A Rack connects outbound to the bus. The Mixer never opens a connection to a Rack.
- Wires between Racks are JetStream streams: a message is persisted before it is acknowledged, and delivered at least once.
- Because the bus persists messages, a bus that carries card data is in scope for [PCI DSS](https://www.pcisecuritystandards.org/) like any other store of it. fluxrig does not tokenize card data.
- The registry, the coat check and the scenario store are key-value buckets on the bus.
- Telemetry and the audit trail reach the Mixer over the bus.
- The Mixer embeds a NATS server. Several Mixers, client certificates and a user for each Rack use a NATS cluster you run. See [high availability](https://fluxrig.org/docs/reference/platform/high-availability).

A Rack starts from its own identity when the Mixer is away, and keeps running what stays inside it.

## Run it

You need Go 1.27.5 or later, make, a C compiler (the Mixer stores its telemetry in DuckDB), and swag, which regenerates the Mixer's OpenAPI spec during the build:

```bash
go install github.com/swaggo/swag/cmd/swag@v1.16.6
```

`make build-bin` builds the binaries. `make build` also runs the linters first, so it needs [golangci-lint](https://golangci-lint.run/) too. Build the binaries, then start a Mixer with the getting-started scenario and a Rack beside it. The Mixer does not start without an API token. The Rack does not need it:

```bash
git clone https://github.com/jaab-tech/fluxrig.git
cd fluxrig
make build-bin
export FLUXRIG_API_AUTH_TOKEN=$(openssl rand -hex 16)
./bin/fluxrig-mixer --auto-adopt examples/scenarios/getting_started.yaml
```

In a second terminal:

```bash
./bin/fluxrig rack
```

The Rack then prints a JSON message every two seconds:

```text
{"flux_id":"...","metrics":{"cpu_pct":42,"mem_mb":1024},"message":"Hello from fluxrig Getting Started!"}
```

The [quickstart](https://fluxrig.org/docs/tutorials/quickstart) explains what runs, how the `bento` configuration works, and how to read the telemetry.

fluxrig is before 1.0 and follows [Semantic Versioning](https://semver.org/), so a minor version can change the scenario format or the API. The [changelog](https://fluxrig.org/docs/changelog) lists every change.

## Testing with Robot Framework

The repository carries Robot Framework suites in [`test/robot/`](test/robot/). Each suite starts a real Mixer and Racks and drives protocol traffic through them: functional cases, load, and chaos, with Toxiproxy cutting links mid-load. `make` builds the binaries first:

```bash
make test-robot             # the functional suites
make test-robot-conductor   # the payment switch under load and chaos
```

One result, with the conditions that produced it: **9,000 transactions from 60 terminals, 0 replies cross-wired, 0 failed**, at about 1,000 transactions a second with a p99 of about 110 ms. With one scheme link cut mid-load, only that scheme's BIN fell back to declines, no reply went to the wrong terminal, and approvals came back when the link did.

That is one run of `make test-robot-conductor` on an Apple M2 (8 cores): one machine over loopback, simulators sharing the CPU, telemetry on, commit `cac3432`, 2026-07-30. It is evidence of correctness under load, not a capacity benchmark. [The run and its caveats](https://fluxrig.org/docs/tutorials/payment-switch-conductor#results-from-a-real-run).

[Robot Framework testing](https://fluxrig.org/docs/tutorials/iso8583_robot_suite) shows how to write a suite. `make regression` runs the shell-based end-to-end scenarios in [`test/e2e/`](test/e2e/).

### Traffic from the spec

The spec that parses a message can also produce and answer it. The `sim_source` and `sim_responder` gears generate load and play the authorizer, and the `observer` gear above measures the round trips. The two simulation gears are commercial: they live in [fluxrig-ent](https://github.com/jaab-tech/fluxrig-ent) under the Business Source License 1.1, free to read, copy and use non-production. See [Traffic from the spec](https://fluxrig.org/docs/tutorials/simulation).

## Documentation

Everything is at [fluxrig.org/docs](https://fluxrig.org/docs): the [architecture](https://fluxrig.org/docs/architecture/overview), the [gear reference](https://fluxrig.org/docs/reference/gears/overview), the [tutorials](https://fluxrig.org/docs/tutorials), and the [changelog](https://fluxrig.org/docs/changelog), which carries the release notes.

## Contributing

See the [contributing guide](CONTRIBUTING.md) and the [code of conduct](CODE_OF_CONDUCT.md). Questions and help are on [Discord](https://discord.gg/drwSCCWFV7).

## Acknowledgments

This project was developed with significant assistance from AI coding tools, including [Antigravity](https://deepmind.google/) (Google DeepMind), [Claude](https://anthropic.com/) (Anthropic), [Gemini](https://deepmind.google/technologies/gemini/) (Google), [Cursor](https://cursor.com/), and [GitHub Copilot](https://github.com/features/copilot). See [NOTICE](NOTICE) for full details.

## License

**fluxrig** is licensed under the Apache 2.0 License. See [LICENSE](LICENSE) for details.

Copyright (c) 2025-2026 [JAAB Tech SAS](https://jaab.tech), Uruguay.
