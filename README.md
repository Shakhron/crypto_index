# crypto_index

Реалтайм-индексатор для подписанных кошельков. Первая сеть — **EVM**; контракты
событий заложены под другие family. Короткое окно последних блоков (reorg /
confirmations), mempool, история и балансы по подпискам.

## Зафиксированные решения

| Тема | Решение |
|---|---|
| Сети | CAIP-2 + `family`; первый scanner — EVM |
| Окно блоков | `configs/chains/*.yaml` (window, confirmations, finality) |
| Статусы tx | `mempool → pending → confirmed → finalized` (+ dropped/reverted) |
| История нового кошелька | Initial load через внешние провайдеры |
| Traces | На включении в блок; на шину — только value-transfers |
| Подписки | Единый registry; миллионы кошельков |
| Mempool | В скоупе: отдельный топик, best-effort до inclusion |
| Шина | JSON события в `contracts/event` |
| Структура репо | Один репозиторий, отдельный Go-модуль на сервис |
| Методика | TDD |

## Сервисы

```
crypto_index/
├── go.work
├── configs/chains/
├── deploy/
├── contracts/     # события, модели, схемы
├── scanner/
├── processor/
├── registry/
├── history/
└── balances/
```

Поток данных:

```
RPC → scanner → Redpanda (network.<chain>.blocks / .mempool)
                      ↓
         processor | history | balances
                      ↑
              registry (subscriptions)
```

Сервисы на горячем пути **не вызывают друг друга синхронно**. `processor`,
`history` и `balances` — независимые consumer group'ы одной шины.

## Правила разработки

1. Новый код только по TDD.
2. Контракты событий меняются в `contracts`, затем подтягиваются сервисами.
3. Секреты RPC — через `${ENV}` в конфигах сетей, не в репозитории.
4. Перед завершением любой задачи: `make check`.

## Инструменты

```bash
go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@latest

make check   # go vet + golangci-lint + go test -race по всем модулям
make fmt     # gofumpt + goimports
make tidy    # go mod tidy во всех модулях
```

Импорты между сервисами запрещены линтером (`depguard` в `.golangci.yml`).

## Локальная инфра

```bash
docker compose -f deploy/docker-compose.yml up -d
```

Поднимает Redpanda (+ console на `:8080`), Postgres, Redis.

## Запуск tip scanner (одна сеть, один процесс)

```bash
docker compose -f deploy/docker-compose.yml up -d
export ALCHEMY_API_KEY=...
export CHAIN_CONFIG=configs/chains/ethereum.yaml
export KAFKA_BROKERS=127.0.0.1:19092
# optional: export START_HEIGHT=12345678  # иначе tip или восстановленное окно
# optional: export WINDOW_PATH=var/scanner-window.json
# optional: export METRICS_ADDR=:9090
# optional: export LOG_LEVEL=info  # debug|info|warn|error
go run ./scanner/cmd/scanner
```

Публикует `block_reverted` / `block_added` / `block_confirmed` / `block_finalized`
в `network.<chain>.blocks`. Голова: websocket `newHeads` с poll fallback.
Окно пишется в `WINDOW_PATH` и поднимается после рестарта. Метрики: `:9090/metrics`.
Логи: JSON в stdout (`LOG_LEVEL`), удобно забирать в Loki/Alloy.
Mempool: pending hashes + `eth_getTransactionByHash`, события в `network.<chain>.mempool`.
Leader election пока не включён (одна реплика на сеть).

## Текущее состояние

- `contracts/event` — JSON-схема v1: блоки, mempool, subscriptions
- `scanner/cmd/scanner` — newHeads/poll → canonical → normalize → Redpanda; mempool hashes+lookup
- `scanner/internal/canonical` — скользящее окно и детекция reorg
- `scanner/internal/chain` — загрузка/валидация конфигов сетей
- `scanner/internal/rpc` — пул JSON-RPC: failover, RPS limit, routing traces
- `scanner/internal/evm` — headers, BlockByHash, receipts, internal value transfers
- `scanner/internal/normalize` / `ingest` / `head` / `mempool` / `bus` — tip + mempool pipeline
- `configs/chains/` — ethereum, base, bsc, arbitrum, polygon
- `deploy/docker-compose.yml`
