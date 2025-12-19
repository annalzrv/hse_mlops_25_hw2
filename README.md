# HW2: Real-Time Fraud Detection System

Система real-time обнаружения мошеннических транзакций с использованием Kafka, PostgreSQL и Streamlit.

## Структура проекта

```
hw2/
├── docker-compose.yaml
├── init.sql
├── README.md
│
├── services/
│   ├── fraud_detector/
│   │   ├── app/
│   │   │   └── app.py
│   │   ├── src/
│   │   │   ├── preprocessing.py
│   │   │   └── scorer.py
│   │   ├── models/
│   │   │   └── my_catboost.cbm
│   │   ├── encodings/
│   │   │   └── feature_encodings.json
│   │   ├── Dockerfile
│   │   └── requirements.txt
│   │
│   ├── score_consumer/
│   │   ├── app.py
│   │   ├── Dockerfile
│   │   └── requirements.txt
│   │
│   └── interface/
│       ├── app.py
│       ├── Dockerfile
│       └── requirements.txt
│
└── tests/
    └── test_medium.csv
```

## Архитектура

```
┌─────────────────┐     ┌─────────────────┐     ┌─────────────────┐
│   Streamlit UI  │────▶│      Kafka      │────▶│ Fraud Detector  │
│   (interface)   │     │  transactions   │     │   (ML service)  │
└─────────────────┘     └─────────────────┘     └────────┬────────┘
        ▲                                                │
        │                                                ▼
        │               ┌─────────────────┐     ┌─────────────────┐
        │               │   PostgreSQL    │◀────│      Kafka      │
        │               │   (результаты)  │     │    scoring      │
        │               └────────┬────────┘     └─────────────────┘
        │                        │                       ▲
        │                        │              ┌────────┴────────┐
        └────────────────────────┘              │ Score Consumer  │
                                                └─────────────────┘
```

### Поток данных

1. Streamlit UI — загрузка CSV с транзакциями
2. Kafka (transactions topic) — очередь сообщений
3. Fraud Detector — ML скоринг каждой транзакции
4. Kafka (scoring topic) — результаты скоринга
5. Score Consumer — запись в PostgreSQL
6. PostgreSQL — хранение результатов
7. Streamlit UI — визуализация результатов

## Запуск

### Предварительные требования

- Docker
- Docker Compose

### Запуск системы

```bash
docker-compose up --build
```

### Доступные интерфейсы

| Сервис | URL | Описание |
|--------|-----|----------|
| Streamlit UI | http://localhost:8501 | Загрузка данных и визуализация |
| Kafka UI | http://localhost:8080 | Мониторинг Kafka топиков |
| PostgreSQL | localhost:5433 | База данных (user: mlops, pass: mlops123) |

## Использование

### 1. Загрузка данных

- Откройте http://localhost:8501
- Перейдите на вкладку "Отправка данных"
- Загрузите CSV файл (например, `tests/test_medium.csv`)
- Нажмите "Отправить в Kafka"

### 2. Просмотр результатов

- Перейдите на вкладку "Результаты скоринга"
- Нажмите "Обновить данные"
- Просматривайте метрики, графики и таблицу фродов

### 3. Мониторинг Kafka

- Откройте http://localhost:8080
- Смотрите топики `transactions` и `scoring`

## Технологии

- Kafka — потоковая обработка сообщений
- PostgreSQL — хранение результатов
- CatBoost — ML модель для детекции фрода
- Streamlit — веб-интерфейс
- Docker — контейнеризация

## Feature Engineering

Статистики для feature engineering (mean encodings, category mappings) предварительно вычислены из обучающей выборки и сохранены в `encodings/feature_encodings.json`. Это позволяет:

- Уменьшить размер репозитория (90 KB вместо 138 MB)
- Ускорить запуск сервиса
- Не хранить исходные данные

## Остановка

```bash
docker-compose down
```

Для полной очистки (включая volumes):

```bash
docker-compose down -v
```
