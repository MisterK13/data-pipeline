# Data Pipeline на Go

Высокопроизводительный пайплайн обработки данных на Go с поддержкой потокового чтения, валидации, обогащения через API, агрегации и записи результатов.

## 🚀 Возможности

- **📖 Потоковое чтение** — JSON (массив/NDJSON) и CSV с кастомным декодированием
- **🔍 Валидация** — гибкая система правил с поддержкой regexp и кастомных валидаторов
- **🔧 Обогащение** — асинхронные запросы к внешним API с кэшированием и rate limiting
- **📊 Агрегация** — группировка данных с настраиваемым интервалом и лимитом сброса
- **💾 Мульти-запись** — JSON, CSV, консоль с возможностью одновременной записи в несколько форматов
- **⚡ Производительность** — конкурентная обработка, пулы объектов, потокобезопасность
- **🎯 Контекст** — graceful shutdown и отмена операций

## 📦 Установка

```bash
git clone https://github.com/yourusername/data-pipeline.git
cd data-pipeline
go mod download
```

## 🏃 Быстрый старт
1. Запуск Mock API сервера
```bash
go run cmd/mock-api/main.go
```
2. Запуск пайплайна
```bash
# Обработка JSON файла с выводом в консоль
go run cmd/pipeline/main.go \
    -file testdata/sample.json \
    -format console \
    -api http://localhost:8080 \
    -verbose

# Обработка CSV файла с записью в JSON
go run cmd/pipeline/main.go \
    -file testdata/sample.csv \
    -format json \
    -output result.json \
    -api http://localhost:8080

# Полный пайплайн с кастомными настройками
go run cmd/pipeline/main.go \
    -file testdata/sample.json \
    -format csv \
    -output result.csv \
    -api http://localhost:8080 \
    -batch 100 \
    -rate 20 \
    -cache 1000 \
    -flush-interval 10s \
    -flush-count 10000
```