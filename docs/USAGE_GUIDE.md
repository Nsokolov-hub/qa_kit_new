# 📘 Полная инструкция по использованию QA Kit

Добро пожаловать в расширенную версию **QA Kit** — полигон для отработки сложных тем микросервисной архитектуры, тестирования и распределённых систем.

---

## 🚀 Быстрый старт

### Запуск всего стека
```bash
docker-compose up -d
```

### Проверка статуса
```bash
docker-compose ps
```

### Остановка
```bash
docker-compose down
```

### Остановка с очисткой данных (БД, очереди, кэш)
```bash
docker-compose down -v
```

---

## 🗺️ Карта сервисов и порты

| Сервис | Порт | Описание | Health Check |
|--------|------|----------|--------------|
| **API Gateway** | 8000 | Единая точка входа, роутинг | `http://localhost:8000/health` |
| **User Service** | 8001 | Управление пользователями, авторизация | `http://localhost:8001/health` |
| **Order Service** | 8002 | Управление заказами | `http://localhost:8002/health` |
| **Notification Service** | 8003 | Email, SMS, Push уведомления | `http://localhost:8003/health` |
| **Payment Service** | 8004 | Обработка платежей, Circuit Breaker | `http://localhost:8004/health` |
| **Inventory Service** | 8005 | Управление запасами товаров | `http://localhost:8005/health` |
| **Analytics Service** | 8006 | Сбор аналитики, Elasticsearch | `http://localhost:8006/health` |
| **Saga Orchestrator** | 8007 | Оркестрация распределённых транзакций | `http://localhost:8007/health` |

---

## 🛢️ Базы данных и хранилища

| Компонент | Порт | Тип | Credentials |
|-----------|------|-----|-------------|
| **PostgreSQL (Main)** | 5432 | Основная БД | `postgres/postgres` |
| **MongoDB** | 27017 | Документоориентированная БД | - |
| **Redis** | 6379 | Кэш, брокер сообщений | - |
| **Elasticsearch** | 9200 | Поисковый движок | - |
| **Kibana** | 5601 | Визуализация логов | - |
| **pgAdmin** | 5050 | GUI для PostgreSQL | `admin@admin.com/admin` |

---

## 📡 Kafka Топики

| Топик | Описание | Producer | Consumer |
|-------|----------|----------|----------|
| `orders.created` | Новый заказ создан | Order Service | Payment, Inventory, Notification |
| `orders.confirmed` | Заказ подтверждён | Payment Service | Order, Analytics |
| `orders.cancelled` | Заказ отменён | Order/Saga | Inventory, Notification |
| `payments.processed` | Платёж обработан | Payment Service | Order, Analytics |
| `payments.failed` | Платёж не прошёл | Payment Service | Order, Saga |
| `inventory.reserved` | Товар зарезервирован | Inventory Service | Order, Saga |
| `inventory.released` | Резерв снят | Inventory Service | Order, Saga |
| `notifications.send` | Отправить уведомление | Любой сервис | Notification Service |
| `analytics.events` | События для аналитики | Все сервисы | Analytics Service |
| `dead_letter_queue` | Ошибочные сообщения | - | - |
| `outbox.events` | Transactional Outbox | Outbox Worker | Все сервисы |

### Просмотр топиков
```bash
docker exec -it kafka-broker kafka-topics --bootstrap-server localhost:9092 --list
```

### Чтение сообщений из топика
```bash
docker exec -it kafka-broker kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic orders.created \
  --from-beginning
```

### Отправка сообщения в топик
```bash
echo '{"order_id": "123", "user_id": "1", "total": 100}' | \
docker exec -i kafka-broker kafka-console-producer \
  --bootstrap-server localhost:9092 \
  --topic orders.created
```

---

## 🔧 API Endpoints

### API Gateway (port 8000)

#### Пользователи
```bash
# Создать пользователя
curl -X POST http://localhost:8000/api/users \
  -H "Content-Type: application/json" \
  -d '{"email": "test@example.com", "name": "Test User"}'

# Получить всех пользователей
curl http://localhost:8000/api/users

# Получить пользователя по ID
curl http://localhost:8000/api/users/{id}
```

#### Заказы
```bash
# Создать заказ
curl -X POST http://localhost:8000/api/orders \
  -H "Content-Type: application/json" \
  -d '{"user_id": "1", "items": [{"product_id": "1", "quantity": 2}]}'

# Получить все заказы
curl http://localhost:8000/api/orders

# Получить заказ по ID
curl http://localhost:8000/api/orders/{id}

# Отменить заказ
curl -X POST http://localhost:8000/api/orders/{id}/cancel
```

#### Платежи
```bash
# Создать платёж
curl -X POST http://localhost:8000/api/payments \
  -H "Content-Type: application/json" \
  -d '{"order_id": "1", "amount": 100, "card_number": "4111111111111111"}'

# Получить статус платежа
curl http://localhost:8000/api/payments/{id}
```

#### Товары (Inventory)
```bash
# Получить все товары
curl http://localhost:8000/api/products

# Получить товар по ID
curl http://localhost:8000/api/products/{id}

# Зарезервировать товар
curl -X POST http://localhost:8000/api/inventory/reserve \
  -H "Content-Type: application/json" \
  -d '{"product_id": "1", "quantity": 2, "order_id": "1"}'

# Освободить резерв
curl -X POST http://localhost:8000/api/inventory/release \
  -H "Content-Type: application/json" \
  -d '{"product_id": "1", "quantity": 2, "order_id": "1"}'
```

#### Уведомления
```bash
# Отправить уведомление
curl -X POST http://localhost:8000/api/notifications \
  -H "Content-Type: application/json" \
  -d '{"user_id": "1", "type": "email", "message": "Hello!"}'

# Получить историю уведомлений
curl http://localhost:8000/api/notifications?user_id=1
```

#### Аналитика
```bash
# Получить события
curl http://localhost:8000/api/analytics/events

# Поиск событий
curl "http://localhost:8000/api/analytics/search?q=order"
```

#### Saga Orchestrator
```bash
# Запустить Saga для создания заказа
curl -X POST http://localhost:8000/api/saga/create-order \
  -H "Content-Type: application/json" \
  -d '{"user_id": "1", "items": [{"product_id": "1", "quantity": 2}], "payment_info": {"card": "4111111111111111"}}'

# Получить статус Saga
curl http://localhost:8000/api/saga/{saga_id}

# Откатить Saga
curl -X POST http://localhost:8000/api/saga/{saga_id}/compensate
```

---

## 📚 Практические сценарии для тестирования

### 1. ✅ Happy Path: Полный цикл заказа

```bash
# 1. Создать пользователя
USER=$(curl -s -X POST http://localhost:8000/api/users \
  -H "Content-Type: application/json" \
  -d '{"email": "john@example.com", "name": "John"}')
USER_ID=$(echo $USER | jq -r '.id')

# 2. Создать заказ
ORDER=$(curl -s -X POST http://localhost:8000/api/orders \
  -H "Content-Type: application/json" \
  -d "{\"user_id\": \"$USER_ID\", \"items\": [{\"product_id\": \"1\", \"quantity\": 1}]}")
ORDER_ID=$(echo $ORDER | jq -r '.id')

# 3. Оплатить заказ
curl -X POST http://localhost:8000/api/payments \
  -H "Content-Type: application/json" \
  -d "{\"order_id\": \"$ORDER_ID\", \"amount\": 100, \"card_number\": \"4111111111111111\"}"

# 4. Проверить уведомления
curl "http://localhost:8000/api/notifications?user_id=$USER_ID"

# 5. Проверить аналитику
curl "http://localhost:8000/api/analytics/search?q=$ORDER_ID"
```

### 2. 🔄 Saga Pattern: Распределённая транзакция

```bash
# Запустить Saga
SAGA=$(curl -s -X POST http://localhost:8000/api/saga/create-order \
  -H "Content-Type: application/json" \
  -d '{"user_id": "1", "items": [{"product_id": "1", "quantity": 5}], "payment_info": {"card": "4111111111111111"}}')
SAGA_ID=$(echo $SAGA | jq -r '.saga_id')

# Мониторить статус
watch -n 2 "curl -s http://localhost:8000/api/saga/$SAGA_ID | jq"

# При ошибке - компенсация
curl -X POST http://localhost:8000/api/saga/$SAGA_ID/compensate
```

### 3. ⚡ Circuit Breaker: Тест отказоустойчивости

```bash
# Эмулировать множественные неудачные платежи
for i in {1..10}; do
  curl -X POST http://localhost:8000/api/payments \
    -H "Content-Type: application/json" \
    -d '{"order_id": "fail", "amount": 100, "card_number": "0000000000000000"}'
  sleep 0.5
done

# Проверить состояние Circuit Breaker
curl http://localhost:8000/api/payments/circuit-state
```

### 4. 🐌 Rate Limiting: Тест ограничения запросов

```bash
# Отправить 20 запросов быстро
for i in {1..20}; do
  echo "Request $i:"
  curl -s -o /dev/null -w "%{http_code}\n" http://localhost:8000/api/products
  sleep 0.1
done

# Ожидание сброса лимита
sleep 60
```

### 5. 📦 Transactional Outbox: Гарантированная доставка

```bash
# Создать заказ (сообщение попадёт в outbox таблицу)
curl -X POST http://localhost:8000/api/orders \
  -H "Content-Type: application/json" \
  -d '{"user_id": "1", "items": [{"product_id": "1", "quantity": 1}]}'

# Проверить outbox таблицу
docker exec -it postgres psql -U postgres -d qa_kit \
  -c "SELECT * FROM outbox_events ORDER BY created_at DESC LIMIT 5;"

# Outbox Worker автоматически отправит сообщения в Kafka
```

### 6. 🔍 Поиск через Elasticsearch

```bash
# Индексировать события
curl -X POST http://localhost:8000/api/analytics/index

# Поиск по событиям
curl "http://localhost:8000/api/analytics/search?q=payment"

# Агрегация по типам событий
curl http://localhost:8000/api/analytics/aggregate
```

### 7. 💾 Работа с базой данных

```bash
# Подключиться к PostgreSQL
docker exec -it postgres psql -U postgres -d qa_kit

# Полезные запросы:
# Показать все таблицы
\dt

# Посмотреть структуру таблицы
\d users

# Посмотреть последние заказы
SELECT * FROM orders ORDER BY created_at DESC LIMIT 10;

# Посмотреть события outbox
SELECT * FROM outbox_events ORDER BY created_at DESC LIMIT 10;

# Выйти
\q
```

### 8. 🎭 Chaos Engineering: Тест устойчивости

```bash
# Остановить Payment Service
docker stop payment-service

# Попытаться создать заказ (должен сработать fallback)
curl -X POST http://localhost:8000/api/orders \
  -H "Content-Type: application/json" \
  -d '{"user_id": "1", "items": [{"product_id": "1", "quantity": 1}]}'

# Запустить сервис обратно
docker start payment-service

# Проверить восстановление
curl http://localhost:8000/api/payments/health
```

---

## 🧪 Тестирование

### Запустить все тесты
```bash
docker-compose exec api-gateway pytest
docker-compose exec user-service pytest
docker-compose exec order-service pytest
# ... и так далее для каждого сервиса
```

### Запустить конкретный тест
```bash
docker-compose exec order-service pytest tests/test_saga.py -v
```

### Нагрузочное тестирование (Locust)
```bash
# Запустить Locust
docker-compose up locust

# Открыть в браузере
# http://localhost:8089
```

### Контрактное тестирование (Pact)
```bash
docker-compose exec api-gateway pytest tests/test_contracts.py -v
```

---

## 📊 Мониторинг и логи

### Логи всех сервисов
```bash
docker-compose logs -f
```

### Логи конкретного сервиса
```bash
docker-compose logs -f order-service
```

### Kibana (визуализация логов)
Откройте в браузере: `http://localhost:5601`

### Prometheus (метрики)
Откройте в браузере: `http://localhost:9090`

### Grafana (дашборды)
Откройте в браузере: `http://localhost:3000`  
Логин/пароль: `admin/admin`

---

## 🔐 Безопасность

### Генерация токена (если включена авторизация)
```bash
curl -X POST http://localhost:8000/api/auth/login \
  -H "Content-Type: application/json" \
  -d '{"email": "test@example.com", "password": "password123"}'
```

### Использование токена
```bash
TOKEN="your_jwt_token"
curl http://localhost:8000/api/users \
  -H "Authorization: Bearer $TOKEN"
```

---

## 🧹 Очистка данных

### Очистить базу данных
```bash
docker exec -it postgres psql -U postgres -d qa_kit -c "
TRUNCATE TABLE users, orders, payments, inventory, notifications RESTART IDENTITY CASCADE;
"
```

### Очистить Redis
```bash
docker exec -it redis redis-cli FLUSHALL
```

### Очистить Elasticsearch индексы
```bash
curl -X DELETE "http://localhost:9200/_all"
```

---

## 🎓 Учебные задания

### Уровень 1: Basic
- [ ] Создать пользователя и проверить в БД
- [ ] Создать заказ и отследить сообщение в Kafka
- [ ] Отправить уведомление и проверить доставку

### Уровень 2: Intermediate
- [ ] Реализовать тест на полный цикл заказа
- [ ] Протестировать Circuit Breaker
- [ ] Проверить работу Rate Limiting

### Уровень 3: Advanced
- [ ] Протестировать Saga с компенсирующими транзакциями
- [ ] Реализовать хаос-тест (остановка сервисов)
- [ ] Написать нагрузочный тест с проверкой деградации

### Уровень 4: Expert
- [ ] Добавить новый сервис в архитектуру
- [ ] Реализовать свой паттерн (CQRS, Event Sourcing)
- [ ] Настроить распределённый трейсинг

---

## 🆘 Troubleshooting

### Сервис не запускается
```bash
# Проверить логи
docker-compose logs <service-name>

# Пересоздать контейнер
docker-compose up -d --force-recreate <service-name>
```

### Kafka не работает
```bash
# Перезапустить Kafka
docker-compose restart kafka-broker

# Проверить топики
docker exec -it kafka-broker kafka-topics --bootstrap-server localhost:9092 --list
```

### База данных недоступна
```bash
# Проверить статус
docker-compose ps postgres

# Перезапустить
docker-compose restart postgres

# Проверить подключение
docker exec -it postgres pg_isready -U postgres
```

### Port уже занят
```bash
# Найти процесс на порту
lsof -i :8000

# Убить процесс
kill -9 <PID>

# Или изменить порт в docker-compose.yml
```

---

## 📖 Дополнительные ресурсы

- [Документация по паттернам](docs/guides/advanced-patterns.md)
- [Архитектурная схема](docs/architecture/overview.md)
- [Примеры тестов](tests/examples/)
- [Чек-листы для тестировщиков](docs/checklists/)

---

## 🎉 Готово!

Теперь у вас есть полноценный полигон для отработки:
- ✅ Микросервисной архитектуры
- ✅ Распределённых транзакций (Saga)
- ✅ Асинхронной коммуникации (Kafka)
- ✅ Паттернов отказоустойчивости
- ✅ Нагрузочного тестирования
- ✅ Chaos Engineering
- ✅ Мониторинга и логирования

**Happy Testing! 🚀**
