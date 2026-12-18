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

## Текущее состояние

- `contracts/event` — JSON-схема v1: блоки, mempool, subscriptions
- `scanner/internal/canonical` — скользящее окно и детекция reorg
- `scanner/internal/chain` — загрузка/валидация конфигов сетей
- `scanner/internal/rpc` — пул JSON-RPC: failover, RPS limit, routing traces
- `configs/chains/` — ethereum, base, bsc, arbitrum, polygon
- `deploy/docker-compose.yml`
