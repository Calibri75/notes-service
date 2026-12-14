# Справочник контрактов (Single Source of Truth)

## 1. REST API Эндпоинты

| Метод | URL | Коды ответа | Описание и бизнес-правила |
| :--- | :--- | :--- | :--- |
| `GET` | `/health` | `200` | Проверка жизни сервиса: `{"status": "ok"}` |
| `POST` | `/api/v1/users` | `201`, `409`, `422` | Создание пользователя (`email` уникальный, `name` 1..100) |
| `POST` | `/api/v1/notes` | `201`, `404`, `422` | Создание заметки (`title` 1..200). Событие `note_created` |
| `GET` | `/api/v1/notes` | `200` | Список заметок. Фильтры: `?user_id=&category_id=` |
| `GET` | `/api/v1/notes/{note_id}` | `200`, `404` | Получение заметки по ID |
| `PATCH` | `/api/v1/notes/{note_id}` | `200`, `404`, `422` | Частичное обновление заметки |
| `DELETE` | `/api/v1/notes/{note_id}` | `204`, `404` | Удаление заметки (каскад на напоминания). Событие `note_deleted` |
| `POST` | `/api/v1/notes/{note_id}/reminders` | `201`, `404`, `422` | Создание напоминания (`remind_at` ISO-8601, статус `pending`). Событие `reminder_created` |
| `PATCH` | `/api/v1/reminders/{id}/status` | `200`, `400`, `404`, `422` | Смена статуса (`pending`, `done`, `cancelled`). Запрещено `cancelled` -> `done` (`400`). Событие `reminder_status_changed` |

### Формат ошибок API
Все ошибки (`400`, `404`, `409`, `422`, `500`) возвращают единый JSON без стектрейса:
```json
{
  "detail": "Описание ошибки"
}
```

---

## 2. События Apache Kafka

- **Топик:** `notes_events` (переменная окружения `KAFKA_TOPIC`)
- **Типы событий (`event_type`):** `note_created`, `note_deleted`, `reminder_created`, `reminder_status_changed`

### Формат сообщения
```json
{
  "event_id": "550e8400-e29b-41d4-a716-446655440000",
  "event_type": "reminder_status_changed",
  "entity_id": 42,
  "user_id": 1,
  "timestamp": "2026-11-27T18:00:00Z",
  "payload": {
    "old_status": "pending",
    "new_status": "done"
  }
}
```

---

## 3. Порты сервисов в Docker Compose

- `5432` — PostgreSQL 16 (`notes_db`, `notes_test_db`, `airflow`)
- `9092` — Apache Kafka (KRaft)
- `8081` — Kafka UI
- `8123` — ClickHouse HTTP
- `8080` — Apache Airflow UI
- `8000` — FastAPI Backend (`/docs`, `/health`)