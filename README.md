# Async Web Crawler

Асинхронный веб-краулер на Python (`aiohttp`, `asyncio`, `BeautifulSoup4`/`lxml`, `aiofiles`, `aiosqlite`, `PyYAML`) с поддержкой очереди с приоритетами, ограничением параллелизма, `robots.txt`, rate limiting, повторными попытками, circuit breaker (временная блокировка запросов к недоступному домену после серии ошибок), слоем хранения (JSON / JSONL / CSV / SQLite), `sitemap.xml`, расширенной статистикой, HTML-отчётами и CLI.

## Архитектура проекта

```text
crawler/
├── Makefile                        # Короткие команды запуска (make demo/run/test/...)
├── crawler.py                      # CLI-интерфейс (argparse)
├── config.yaml                     # Пример YAML-конфигурации
├── requirements.txt                # Зависимости проекта
├── src/
│   ├── main.py                     # Демонстрационные сценарии
│   └── crawler/
│       ├── __init__.py             # Публичный API пакета
│       ├── advanced_crawler.py     # AdvancedCrawler — финальная интеграция
│       ├── async_crawler.py        # Базовый асинхронный краулер
│       ├── cli.py                  # Обработка аргументов и запуск CLI
│       ├── config.py               # Загрузка и валидация YAML/JSON конфигов
│       ├── crawler_queue.py        # Приоритетная очередь URL и нормализация
│       ├── errors.py               # Иерархия и классификация ошибок
│       ├── html_parser.py          # Извлечение заголовков, текста, ссылок, метаданных
│       ├── logging_config.py       # Логирование в консоль и файл с ротацией
│       ├── progress.py             # Мониторинг прогресса в реальном времени
│       ├── rate_limiter.py         # Token-bucket rate limiter и backoff
│       ├── retry_strategy.py       # RetryStrategy и CircuitBreaker
│       ├── robots_parser.py        # Парсер robots.txt (RFC 9309)
│       ├── semaphore_manager.py    # Глобальные и per-domain семафоры
│       ├── sitemap_parser.py       # Парсер sitemap.xml и sitemap index (вкл. .gz)
│       ├── stats.py                # CrawlerStats, экспорт в JSON и HTML с графиками
│       └── storage/
│           ├── base.py             # Абстрактный DataStorage и нормализация записей
│           ├── json_storage.py     # JSON и JSON Lines (aiofiles)
│           ├── csv_storage.py      # CSV с автозаголовками (aiofiles)
│           └── sqlite_storage.py   # SQLite с индексами и batch-вставкой (aiosqlite)
└── tests/                          # Unit-, интеграционные и performance-тесты
```

## Установка

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

## Быстрый запуск через `Makefile`

```bash
make help                                              # список всех команд по уровням
make demo                                              # уровень 1: демо + открыть HTML-отчёт
make run                                               # уровень 1: запуск по config.yaml
make crawl URL=https://example.com                     # уровень 2: обход URL с отчётом
make fast URL=https://example.com MAX_PAGES=100        # уровень 2: пресет fast
make polite URL=https://example.com MAX_PAGES=50       # уровень 2: пресет polite (SQLite + robots.txt)
make sitemap SITEMAP=https://example.com/sitemap.xml   # уровень 3: sitemap + rate limit + лог
make test                                              # прогон всех тестов
```

## Использование CLI

Интерфейс построен по принципу трёх уровней — от запуска одной короткой командой до полной настройки всех параметров.

### Уровень 1 — быстрый старт (одна команда)

Запуск вообще без параметров (автоматически берёт `config.yaml`, сохраняет результаты и формирует `output/report.html`):

```bash
python crawler.py
```

Запуск встроенного демо-сценария и сразу открыть HTML-отчёт в браузере:

```bash
python crawler.py --preset demo --open
```

Запуск по любому сайту без флагов (результаты и `output/report.html` создаются автоматически):

```bash
python crawler.py https://example.com --open
```

Доступные встроенные пресеты (`--preset`):
- `demo` — быстрый демонстрационный прогон на нескольких тестовых URL с HTML-отчётом;
- `fast` — высокая параллельность (`max_concurrent=25`), сохранение в JSON;
- `polite` — вежливый режим (`robots.txt`, `2 req/s`), сохранение в SQLite.

### Уровень 2 — базовая настройка

Изменить URL, лимит страниц или пресет:

```bash
python crawler.py https://example.com --preset polite --max-pages 30 --open
```

Или указать свой файл конфигурации (пути к результатам и отчётам задаются внутри `config.yaml`):

```bash
python crawler.py --config config.yaml
```

### Уровень 3 — продвинутый режим (все параметры)

```bash
python crawler.py --sitemap https://example.com/sitemap.xml --max-pages 50 --max-depth 2 --max-concurrent 10 --rate-limit 2.0 --respect-robots --output output/crawler.db --log-file output/crawler.log --stats-json output/stats.json --html-report output/report.html
```

### Основные параметры CLI

| Параметр | Описание |
| --- | --- |
| `URL [URL ...]` | Позиционные стартовые URL (короткая запись вместо `--urls`) |
| `--preset {demo,fast,polite}` | Готовый встроенный профиль настроек |
| `--open` | Автоматически открыть готовый HTML-отчёт в браузере |
| `--no-report` | Отключить автоматическую генерацию HTML/JSON отчётов |
| `--urls URL [URL ...]` | Стартовые URL для краулинга |
| `--sitemap URL [URL ...]` | URL файлов `sitemap.xml` / sitemap index |
| `--max-pages N` | Максимальное количество страниц |
| `--max-depth N` | Максимальная глубина обхода |
| `--max-concurrent N` | Максимальное число одновременных запросов |
| `--output PATH` | Файл сохранения (`.json`, `.jsonl`, `.csv`, `.db`/`.sqlite`) |
| `--config PATH` | Путь к YAML/JSON конфигурационному файлу |
| `--respect-robots` / `--no-respect-robots` | Соблюдение `robots.txt` |
| `--rate-limit FLOAT` | Лимит запросов в секунду |
| `--log-level LEVEL` | Уровень логирования (`DEBUG`, `INFO`, `WARNING`, `ERROR`, `CRITICAL`) |
| `--log-file PATH` | Путь к файлу логов с ротацией |
| `--stats-json PATH` | Экспорт статистики в JSON |
| `--html-report PATH` | Генерация HTML-отчёта с таблицами и SVG-графиками |
| `--no-progress` | Отключить вывод прогресс-бара |

## Использование из Python (API)

```python
import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path("src").resolve()))

from crawler import AdvancedCrawler


async def main() -> None:
    crawler = AdvancedCrawler.from_config("config.yaml")
    async with crawler:
        await crawler.crawl()
        stats = crawler.get_stats()
        print(f"Обработано: {stats['total_pages']} страниц")
        print(f"Успешно: {stats['successful']}")
        print(f"Ошибок: {stats['failed']}")
        crawler.export_to_json("output/stats.json")
        crawler.export_to_html_report("output/report.html")


asyncio.run(main())
```

### Основные классы API

- `AdvancedCrawler`: единая точка входа (`from_config`, `crawl`, `get_stats`, `export_to_json`, `export_to_html_report`, `close`).
- `AsyncCrawler`: низкоуровневый асинхронный движок (`fetch_url`, `fetch_urls`, `fetch_and_parse`, `crawl`).
- `SitemapParser`: `fetch_sitemap(sitemap_url)` с рекурсивным обходом `sitemapindex` и защитой от циклов.
- `CrawlerStats`: подсчёт метрик, распределение по статус-кодам и доменам, `export_to_json`, `export_to_html_report`.
- `CrawlerConfig`: загрузка YAML/JSON (`from_file`, `from_dict`, `to_dict`).
- `JSONStorage`, `CSVStorage`, `SQLiteStorage`: асинхронные хранилища с буферизацией, batch-вставкой и повторами при ошибках записи.

## Руководство по конфигурации (`config.yaml`)

```yaml
start_urls:
  - https://example.com
sitemap_urls: []
max_concurrent: 10
max_per_domain: 5
max_pages: 100
max_depth: 2
connect_timeout: 10.0
read_timeout: 30.0
rate_limit: 5.0
min_delay: 0.0
jitter: 0.0
respect_robots: true
user_agent: AsyncCrawler/1.0
show_progress: true
filters:
  same_domain_only: true
  allowed_domains: []
  include_patterns: []
  exclude_patterns: []
storage:
  type: json
  output: output/results.json
  batch_size: 10
  encoding: utf-8
logging:
  level: INFO
  file: output/crawler.log
  max_bytes: 5242880
  backup_count: 3
  console: true
retry:
  enabled: true
  max_retries: 3
  backoff_factor: 2.0
  base_delay: 0.5
  max_delay: 30.0
  circuit_breaker_threshold: 5
  circuit_breaker_timeout: 30.0
reports:
  html_report: output/report.html
  stats_json: output/stats.json
  auto_open: false
```

Тип хранилища (`storage.type`): `json`, `jsonl`, `csv`, `sqlite`, `none`. При указании только `output` тип определяется автоматически по расширению файла.

## Производительность

Замеры выполнены на локальном `aiohttp`-сервере (`tests/test_performance.py`):

- **Синхронный (`urllib.request`) vs Асинхронный (`AsyncCrawler`, `max_concurrent=15`)**, 30 страниц с задержкой 15 мс:
  - Синхронный: `0.519 с`
  - Асинхронный: `0.080 с` (ускорение **6.52x**)
- **Масштабируемость и память (`tracemalloc`, `max_concurrent=50`)**:

| Страниц | Время | Скорость | Пик памяти |
| --- | --- | --- | --- |
| 100 | 0.169 с | 593.4 стр/с | 1.85 МБ |
| 500 | 0.768 с | 651.4 стр/с | 2.54 МБ |
| 1000 | 1.553 с | 643.8 стр/с | 3.38 МБ |

## Тестирование

```bash
.venv/bin/python -m unittest discover -s tests -v
```
