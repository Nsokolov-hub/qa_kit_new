# QA Kit Extended - Расширенные возможности

Этот документ описывает новые расширенные возможности QA Kit для отработки сложных тем микросервисной архитектуры.

## 📋 Обзор новых компонентов

### Новые сервисы

| Сервис | Порт | Описание |
|--------|------|----------|
| **Notification Service** | 8003 | Управление уведомлениями (email, sms, push) |
| **Payment Service** | 8004 | Обработка платежей с Circuit Breaker и Rate Limiting |
| **Inventory Service** | 8005 | Управление запасами товаров |
| **Analytics Service** | 8006 | Аналитика и поиск через Elasticsearch |
| **Outbox Worker** | - | Transactional Outbox паттерн |
| **Saga Orchestrator** | 8007 | Оркестрация распределённых транзакций (Saga) |

### Новые Kafka топики

```
notifications          # Уведомления пользователям
payments               # Платежные события
inventory              # События инвентаря
analytics              # Аналитические события
dead_letter_queue      # Ошибочные сообщения
order-events-v2        # Обновлённые события заказов
payment-events         # Детальные платежные события
inventory-events       # События запасов
notification-events    # События уведомлений
saga-events            # События Saga оркестрации
outbox-events          # Outbox паттерн события
```

### Базы данных - новые таблицы

```sql
users              # Пользователи
products           # Товары
inventory          # Запасы товаров
order_items        # Элементы заказа
payments           # Платежи
notifications      # Уведомления
outbox_events      # Outbox события
saga_steps         # Шаги Saga
sagas              # Saga транзакции
analytics_events   # Аналитические события
```

## 🚀 Быстрый старт

### Запуск с расширенными компонентами

```bash
# Запуск Redis и создание Kafka топиков
docker-compose -f docker-compose.yml -f docker-compose-extended.yml up -d redis kafka-init

# Запуск всех сервисов
docker-compose -f docker-compose.yml -f docker-compose-extended.yml up -d
```

### Проверка доступности сервисов

```bash
# Health checks
curl http://localhost:8003/health  # Notification
curl http://localhost:8004/health  # Payment
curl http://localhost:8005/health  # Inventory
curl http://localhost:8006/health  # Analytics
curl http://localhost:8007/health  # Saga Orchestrator
```

## 📚 Паттерны и темы для изучения

### 1. Transactional Outbox Pattern

**Цель**: Гарантированная доставка событий в Kafka

**Как работает**:
1. Сохраняем событие в БД в той же транзакции что и бизнес-данные
2. Outbox Worker периодически забирает.pending события
3. Публикует в Kafka
4. Обновляет статус на "published"

**Файлы для изучения**:
- `services/outbox-worker/app/main.py`
- Таблица `outbox_events`

### 2. Saga Pattern (Оркестрация)

**Цель**: Управление распределёнными транзакциями

**Сценарий Order Creation Saga**:
1. Reserve Inventory → если успех, дальше
2. Create Payment → если успех, дальше
3. Send Notification → завершение

**При ошибке**: Компенсация в обратном порядке
- Refund Payment
- Release Inventory

**API**:
```bash
# Создать заказ через Saga
curl -X POST http://localhost:8007/sagas/order \
  -H "Content-Type: application/json" \
  -d '{
    "user_id": 1,
    "items": [{"product_id": 1, "quantity": 2}],
    "total_amount": 99.99,
    "payment_method": "stripe"
  }'

# Проверить статус Saga
curl http://localhost:8007/sagas/order_<id>
```

### 3. Circuit Breaker Pattern

**Реализовано в**: Payment Service

**Состояния**:
- **CLOSED**: Нормальная работа
- **OPEN**: После 5 ошибок, все запросы отклоняются
- **HALF-OPEN**: Через 30 сек пробует один запрос

**Мониторинг**:
```bash
curl http://localhost:8004/health
# {"circuit_breaker_state": "closed"}
```

### 4. Rate Limiting

**Реализовано в**: Payment Service, API REST

**Настройка**:
```yaml
environment:
  RATE_LIMIT_PER_MINUTE: 100
  ENABLE_RATE_LIMIT: "true"
```

**Тестирование**:
```bash
# Быстро отправить 150 запросов
for i in {1..150}; do
  curl http://localhost:8004/payments/... &
done

# Получить 429 Too Many Requests после 100 запросов
```

### 5. Event Sourcing / CQRS основы

**Analytics Service** демонстрирует:
- Сбор всех событий в Elasticsearch
- Отдельная модель для чтения (аналитика)
- Агрегации и поиск

**API**:
```bash
# Поиск событий
curl "http://localhost:8006/analytics/search?query=payment"

# Агрегации по времени
curl http://localhost:8006/analytics/aggregations/order_created?interval=day

# Дашборд метрики
curl http://localhost:8006/analytics/metrics/dashboard?days=7
```

### 6. Consumer Groups

**Группы потребителей**:
- `qa_worker` - базовый worker
- `notification_service_group` - уведомления
- `inventory_service_group` - инвентарь
- `analytics_service_group` - аналитика

**Мониторинг через Kafka UI**: http://localhost:8081

### 7. Dead Letter Queue

**Для обработки ошибочных сообщений**:
```python
# Топик dead_letter_queue
# При повторных ошибках сообщения отправляются сюда
```

## 🔧 Практические задания

### Задание 1: Добавить новый шаг в Saga

1. Создайте шаг "Validate User" перед резервированием инвентаря
2. Добавьте компенсацию при необходимости
3. Протестируйте полный цикл

### Задание 2: Реализовать кэширование в Redis

```python
# В Inventory Service добавить кэш для популярных товаров
redis_client = redis.from_url("redis://redis:6379")

# При запросе inventory:
cached = await redis_client.get(f"inventory:{product_id}")
if cached:
    return json.loads(cached)
```

### Задание 3: Настроить алерты в Prometheus

```yaml
# alerts.yml
groups:
  - name: service_alerts
    rules:
      - alert: HighErrorRate
        expr: rate(http_requests_total{status="500"}[5m]) > 0.1
        for: 2m
```

### Задание 4: Chaos Engineering

**Сценарии для тестирования**:
1. Остановить Payment Service во время Saga
2. Замедлить Kafka (добавить network delay)
3. Заполнить диск (volume limit)
4. Убить случайный под (если Kubernetes)

```bash
# Остановить сервис
docker stop qa_payment_service

# Запустить Saga и наблюдать компенсацию
```

### Задание 5: Контрактное тестирование

Создайте тесты которые проверяют:
1. Формат Kafka сообщений
2. API response схемы
3. Таймауты между сервисами

## 📊 Мониторинг

### Grafana Dashboards

http://localhost:3000

**Метрики для отслеживания**:
- Request rate per service
- Error rates
- Circuit breaker states
- Kafka consumer lag
- Database connection pool

### Prometheus Queries

```promql
# Запросов в секунду по сервисам
rate(http_requests_total[5m])

# Процент ошибок
sum(rate(http_requests_total{status=~"5.."}[5m])) / sum(rate(http_requests_total[5m]))

# Lag Kafka консьюмеров
kafka_consumer_group_lag
```

### Elasticsearch/Kibana

http://localhost:5601

**Индексы**:
- `analytics-events` - все события
- Контейнер логи через Filebeat

## 🧪 Тестовые сценарии

### Сценарий 1: Полный цикл заказа

```bash
# 1. Создать продукт
curl -X POST http://localhost:8005/products \
  -H "Content-Type: application/json" \
  -d '{"name": "Test Product", "price": 49.99, "initial_quantity": 100}'

# 2. Запустить Saga заказа
curl -X POST http://localhost:8007/sagas/order ...

# 3. Проверить уведомления
curl http://localhost:8003/notifications/1

# 4. Посмотреть аналитику
curl http://localhost:8006/analytics/metrics/dashboard
```

### Сценарий 2: Тест Circuit Breaker

```bash
# 1. Искусственно создать ошибки в Payment Service
# (модифицировать код для 100% ошибок)

# 2. Отправить 10 запросов
for i in {1..10}; do
  curl -X POST http://localhost:8004/payments ...
done

# 3. Проверить состояние Circuit Breaker
curl http://localhost:8004/health
# circuit_breaker_state: open

# 4. Подождать 30 сек и проверить восстановление
```

### Сценарий 3: Нагрузочное тестирование

```bash
# Установить k6 или locust
# Создать скрипт нагрузки на 1000 RPS
# Мониторить метрики в Grafana
```

## 🎯 Чеклист компетенций

После работы с расширенной версией вы сможете:

- [ ] Объяснить паттерн Saga и когда его применять
- [ ] Реализовать Transactional Outbox
- [ ] Настроить Circuit Breaker и Rate Limiting
- [ ] Работать с Consumer Groups в Kafka
- [ ] Использовать Redis для кэширования
- [ ] Настраивать поиск и агрегации в Elasticsearch
- [ ] Писать компенсирующие транзакции
- [ ] Мониторить микросервисы через Prometheus/Grafana
- [ ] Проводить Chaos Engineering тесты
- [ ] Понимать trade-offs разных архитектурных решений

## 📖 Дополнительные ресурсы

- [Microservices Patterns by Chris Richardson](https://microservices.io/patterns/)
- [Kafka Documentation](https://kafka.apache.org/documentation/)
- [Resilience4j Circuit Breaker](https://resilience4j.readme.io/)
- [Elasticsearch Guide](https://www.elastic.co/guide/index.html)

---

**Версия документа**: 1.0  
**Последнее обновление**: 2024
