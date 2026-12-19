# crypto_index

A real-time indexer for subscribed wallets.

The first chain family is **EVM**. Shared event contracts are already shaped for
other families. The indexer keeps a short tip window per network, watches the
mempool, and is built so history and balances can follow later — only for
wallets that asked to be tracked.

This is a public pet project. The scanner is the first working service.

## Architecture

Services do not call each other on the hot path. They talk through **Redpanda**
(Kafka API). Each service is its own Go module. The only shared import is
`contracts`.

```text
                 ┌─────────────┐
   chain RPC ──► │   scanner   │ ──► network.<chain>.blocks
                 │  (per net)  │ ──► network.<chain>.mempool
                 └─────────────┘
                        │
                        ▼
                   Redpanda
                        │
        ┌───────────────┼───────────────┐
        ▼               ▼               ▼
   processor        history         balances
        ▲
        │  compacted subscriptions
     registry
```

| Piece | Role |
|---|---|
| `scanner` | Reads one network, owns canonicality, publishes block and mempool events |
| `processor` | Tip views and recent status *(later)* |
| `registry` | Wallet subscriptions *(later)* |
| `history` | Durable wallet transactions *(later)* |
| `balances` | Subscriber balances from chain reads *(later)* |
| `contracts` | JSON event schema shared by every service |

Networks are identified as CAIP-2 ids (`eip155:1`, `eip155:8453`, …) plus a
`family` field. Chain knobs live in `configs/chains/*.yaml`. RPC secrets stay
in the environment as `${ENV}`.

## Status

| Area | State |
|---|---|
| Event schema (`contracts/event`) | v1: blocks, mempool, subscriptions |
| Scanner | Tip ingest, reorgs, confirmations, mempool, metrics, JSON logs |
| Processor, registry, history, balances | Module stubs only |
| Leader election | Not yet; one scanner replica per network |

## Scanner

One process follows **one** network. It is the only component that decides
what the canonical chain is.

### What it does

1. Watches the head over WebSocket `newHeads`, with HTTP polling as fallback.
2. After a height is known, fetches the block, receipts, and traces **by hash**.
3. Reconciles the new head with a sliding window of recent blocks and detects
   reorgs by walking `parentHash`.
4. Normalizes the block: native transfers, ERC-20 / ERC-721 / ERC-1155,
   successful internal value transfers, withdrawals, and touched addresses.
5. Publishes ordered block events.
6. Watches pending transaction hashes, looks each one up, and publishes
   mempool events on a separate topic.

Mempool failures do not stall block ingest. Full calldata and full call trees
are not published.

### Event flow

For one head update the bus order is:

```text
block_reverted*  →  block_added*  →  block_confirmed*  /  block_finalized*
```

| Topic | Key | Events |
|---|---|---|
| `network.<chain>.blocks` | chain id | `block_added`, `block_reverted`, `block_confirmed`, `block_finalized` |
| `network.<chain>.mempool` | `tx_id` | `mempool_tx_added`, `mempool_tx_updated`, `mempool_tx_removed` |

`<chain>` in the topic name is the CAIP-2 id with `:` replaced by `-`, for
example `network.eip155-1.blocks`.

Mempool is best-effort until inclusion. A pending tx can be `replaced`,
`dropped`, `expired`, or `included`. Confirmed chain state comes from block
events; balances will later refresh from the chain, not from mempool deltas.

### Layout

```text
scanner/
├── cmd/scanner/          process entrypoint
├── cmd/smoke/            local ingest without Redpanda
└── internal/
    ├── head/             tip tracking
    ├── canonical/        window and reorgs
    ├── ingest/           head → events
    ├── mempool/          pending set and watcher
    ├── normalize/        EVM → bus events
    ├── evm/              typed JSON-RPC
    ├── rpc/              endpoint pool, rate limits, failover
    ├── bus/              Redpanda publisher
    ├── persist/          window snapshot on disk
    ├── chain/            YAML loader
    ├── servicecfg/       process env
    └── metrics/          Prometheus
```

### Config

| Source | What |
|---|---|
| `CHAIN_CONFIG` | Path to `configs/chains/*.yaml` |
| `KAFKA_BROKERS` | Redpanda / Kafka brokers |
| `START_HEIGHT` | Optional first height; otherwise tip or restored window |
| `WINDOW_PATH` | Window snapshot, default `var/scanner-window.json` |
| `METRICS_ADDR` | Default `:9090` |
| `LOG_LEVEL` | `debug` / `info` / `warn` / `error`, default `info` |

Per-network YAML sets `window`, `confirmations`, `finality`, `block_time`,
trace method, and RPC endpoints.

Shipped configs: Ethereum, Base, BSC, Arbitrum, Polygon, and local Anvil.

### Run locally

Needs Go 1.25+, Docker, and a chain RPC. For a local loop, Anvil is enough.

```bash
# chain
anvil --block-time 1 --steps-tracing

# bus (scanner does not need Postgres or Redis)
docker compose -f deploy/docker-compose.yml up -d redpanda redpanda-console

export CHAIN_CONFIG=configs/chains/anvil.yaml
export KAFKA_BROKERS=127.0.0.1:19092
go run ./scanner/cmd/scanner
```

Against a public RPC, set the provider key from the YAML, for example
`ALCHEMY_API_KEY`, and point `CHAIN_CONFIG` at `configs/chains/ethereum.yaml`.

Useful endpoints:

- metrics: `http://127.0.0.1:9090/metrics`
- Redpanda Console: `http://127.0.0.1:8080`
- logs: JSON on stdout, ready for Loki or similar

On restart the scanner reloads `WINDOW_PATH` and catches up to the tip.
`START_HEIGHT` skips that restore and starts from the given height.

## Repository

```text
crypto_index/
├── contracts/          shared events
├── scanner/            EVM tip + mempool ingest
├── processor/          stub
├── registry/           stub
├── history/            stub
├── balances/           stub
├── configs/chains/     per-network YAML
├── deploy/             local Redpanda, Postgres, Redis
└── go.work
```

Postgres and Redis in Compose are for later services. The scanner only needs
RPC and Redpanda.

## Development

```bash
go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@latest

make check   # vet + lint + race tests
make fmt
make tidy
```

New behavior is written test-first. Event shape changes land in `contracts`
before consumers. Cross-service Go imports are rejected by the linter.
