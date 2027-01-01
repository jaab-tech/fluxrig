# Soak test

A Mixer and two Racks carry a steady load for 30 minutes, the Mixer restarts after a quarter of it, a search of the stored taps runs every few seconds, and then the test reads what the run stored and what it cost.

```bash
make test-soak                    # 30 minutes at 100 messages a second
SOAK_SECONDS=60 make test-soak    # a quick run
```

It needs Linux (it reads CPU and memory from `/proc`) and the `duckdb` CLI of the release that `go.mod` embeds. It takes free ports, so it runs beside other work.

| Variable | Default | What it sets |
| :--- | :--- | :--- |
| `SOAK_SECONDS` | `1800` | Length of the load. |
| `SOAK_RATE` | `100` | Messages a second. |
| `SOAK_OUTAGE` | `10` | Seconds the Mixer stays down in its restart. |
| `SOAK_BIN` | `bin/` | Directory of the `fluxrig` and `fluxrig-mixer` under test, to measure another build. |
| `SOAK_DIR` | `/tmp/fluxrig` | Where the run keeps its files. |
| `SOAK_CPU_RATIO`, `SOAK_MEMORY_GROWTH` | `0.8`, `1.1` | The two limits below. |

## What it checks

| Check | Why it can be exact, or where its limit comes from |
| :--- | :--- |
| Messages counted by each gear | The counters of the gears, summed, also across the restart: the source sends a known number of messages. |
| Spans stored for each gear | Each gear must have its expected number of stored `gear_process` spans by distinct `span_id`, also across the restart. |
| Spans stored twice | None: no `span_id` is stored more than once across the stored spans. |
| Messages per `flux_id` in each gear | The source sends a known number of messages. Each gear's `gear_process` spans must hold that many rows and that many distinct `flux_id` values. FluxID changes between gears, so each gear is checked on its own. Processing one message twice and dropping another keeps net totals equal but lowers distinct `flux_id`s; storing a span twice raises rows. |
| Tap store rows for each tap | Each of the three ports with `keep` in `scenario.yaml` must hold that many rows in `data/taps`, each with its own `msg_id`, also across the restart: a Rack holds the records until the bus has them. The run sets `tap.store.max_rows` and `rack.tap.max_rate` above what it sends. |
| Seconds until a span is stored | A Rack sends spans every 5 s at the latest and the Mixer writes every 5 s. The limit is twice their sum. |
| CPU of the Mixer against the Racks | A ratio of processes on one host in the same minutes, so it does not depend on the host. |
| Memory at the end against the middle | A process that keeps what it should release grows for as long as it runs. The Mixer is judged after its restart, which comes after a quarter of the load. A process may end 10% above its middle or 24 MiB, whichever is more: a Rack uses about 50 MiB and sometimes takes one step of up to 16 MiB. Between the two windows 24 MiB is less than 400 bytes for each message, so a process that keeps its messages fails. |
| Searches of the stored records | One every few seconds, in turn: the newest records, a later page, a filter with the oldest first, and the counts of the chart. Each must get its answer within 10 s. |
| Size of the bus streams | `snake.stream_max_bytes`, set to 64 MiB, which the default run passes several times over. |
| Consumers replaced, error lines | None while the Mixer is up. |
| Panics in `stdout.log` | None: lines starting with `panic: `, `fatal error: ` or `runtime: ` fail the run, including after a recovered process restart. |

The check logic has unit tests that run against small synthetic Parquet files:

```bash
python3 -m unittest discover -s test/soak -p 'test_*.py'
```

At 100 messages a second the CPU ratio is between 0.35 and 0.55. A Mixer that stored its telemetry one row at a time had 1.4. In runs of an hour the memory of the Mixer stopped growing about 10 minutes after its restart, near 520 MiB on a desktop (Intel, 12 threads) and near 545 MiB on a small server (ARM, 2 cores), and stayed there or fell. A Mixer that kept each batch of tap records ended 20% above it. A short run judges memory while the caches still fill, so its memory check can fail with nothing wrong.

At a high rate the restart loses spans by design. A Rack holds a limited amount for the bus while it is away, counts what did not fit in `flux.telemetry.spans_unsent`, and the span check fails and shows that number, which is a lower bound. At 500 messages a second a restart of a few seconds is enough. At the default rate nothing may be lost.

## When it fails

The last line names the directory of the run. `report.json` holds each check and a sample of CPU and memory every few seconds, `*/logs` the logs, and `mixer/data/telemetry` the stored telemetry as Parquet.
