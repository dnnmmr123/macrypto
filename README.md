# macrypto & macrypto_ext

**RU:** Расширяемый CLI-инструмент для крипто-OSINT и анализа транзакционных потоков с модулем `macrypto_ext.py` (поиск общих источников средств, веерных выплат, хронологических цепочек `A -> B`, временных связок, оценки балансов до/после транзакции с расчётом дельты `Δ`, трассировки с дедупликацией по `TXID`, сохранения сессий и экспорта в `.xlsx`/`.csv`).

**EN:** Extendable CLI toolkit for crypto-OSINT and transaction flow analysis featuring the `macrypto_ext.py` module (common funders detection, fanout bursts, chronological `A -> B` bridge paths, time/amount correlation links, around-transaction balance reconstruction with signed delta `Δ`, TXID-deduplicated tracing, run session archiving, and `.xlsx`/`.csv` export).

---

## Содержание / Table of Contents

- [Архитектура и сценарии / Architecture & Workflows](#архитектура-и-сценарии--architecture--workflows)
- [Команды macrypto_ext.py / macrypto_ext.py Commands](#команды-macrypto_extpy--macrypto_extpy-commands)
- [Примеры запуска / Usage Examples](#примеры-запуска--usage-examples)
- [Сессии и экспорт / Sessions & Export](#сессии-и-экспорт--sessions--export)

---

## Архитектура и сценарии / Architecture & Workflows

```mermaid
flowchart TB
    subgraph Core["Базовый слой / Core (macrypto.py)"]
        CLI0["macrypto CLI"]
        Client["BlockchainClient"]
        Events["TransferEvent / FlowEdge"]
        Tags["TagStore"]
        State["STATE_DIR (~/.macrypto)"]
    end

    subgraph Ext["OSINT-расширение / OSINT Extension (macrypto_ext.py)"]
        CLI1["macrypto_ext CLI"]
        Dedup["deduplicate_events()"]

        subgraph Scenarios["Аналитические сценарии / Analysis Workflows"]
            F["funders\nОбщие источники / Common funders"]
            FO["fanout\nВеерные выплаты / Fanout bursts"]
            BP["bridge-path\nХроно-цепочки / Chrono paths A -> B"]
            TL["time-link\nВременные связки / Time & amount links"]
            TB["tx-balances\nБалансы до/после и Δ / Before/after & Δ"]
            TP["trace-pro\nТрассировка + дедуп. / Trace + dedup"]
        end
    end

    subgraph Outputs["Сохранение и выгрузка / Persistence & Export"]
        Runs["~/.macrypto/runs/\nreport.json"]
        XLSX[".xlsx (openpyxl)\nили / or .csv fallback"]
    end

    CLI0 --> Client
    CLI1 --> Client
    Client --> Events
    Tags --> CLI1
    Events --> Dedup

    Dedup --> F
    Dedup --> FO
    Dedup --> BP
    Dedup --> TL
    Dedup --> TB
    Client --> TP

    F --> Runs
    FO --> Runs
    BP --> Runs
    TL --> Runs
    TB --> Runs
    TP --> Runs

    F --> XLSX
    FO --> XLSX
    BP --> XLSX
    TL --> XLSX
    TB --> XLSX
    TP --> XLSX
