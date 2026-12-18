---
title: 'Circuit Breaker'
slug: 'circuit_breaker'
---

# Circuit Breaker

## Проблема

- Недоступный backend продолжает получать запросы.
- Ожидание ответов увеличивает задержки и нагрузку на шлюз.

## Цели

- Ограничить вызовы проблемного сервиса.
- Проверять восстановление и поддерживать fallback.

## Решение

- Добавить `beta_circuit_breaker {}` внутрь `backend`.
- Пустой блок включает значения по умолчанию; без блока защита выключена.
- Маршруты одного именованного backend используют общее состояние.

## Техническая информация

### Параметры

```
{{< attributes >}}
[
  {
    "default": "[500, 502, 503, 504]",
    "description": "HTTP-коды ответа backend, которые учитываются как ошибки.",
    "name": "error_codes",
    "type": "tuple (int)"
  },
  {
    "default": "5",
    "description": "Число последовательных ошибок, после которого Circuit Breaker открывается.",
    "name": "failure_threshold",
    "type": "number"
  },
  {
    "default": "3",
    "description": "Общее число запросов, разрешённых за один период Half-Open.",
    "name": "half_open_max_requests",
    "type": "number"
  },
  {
    "default": "2",
    "description": "Число успешных запросов для закрытия Circuit Breaker из Half-Open.",
    "name": "success_threshold",
    "type": "number"
  },
  {
    "default": "\"60s\"",
    "description": "Время до начала проверки восстановления backend.",
    "name": "timeout",
    "type": "duration"
  }
]
{{< /attributes >}}
```

### Ограничения

- Пороги, лимит и длительность должны быть положительными.
- `success_threshold` не превышает `half_open_max_requests`.
- HTTP-коды: от `100` до `599`.
- Лимит `half_open_max_requests` действует на весь период проверки.
- `timeout` блока — пауза перед проверкой; `timeout` backend — время исходящего запроса.

### Состояния

| Состояние | Поведение | Переход |
|---|---|---|
| `closed` | Запросы разрешены; успех прерывает серию ошибок. | Порог ошибок → `open`. |
| `open` | Отказ без вызова backend. | Первый запрос после паузы → `half-open`. |
| `half-open` | Ограниченное число пробных запросов. | Порог успехов → `closed`; первая ошибка → `open`. |

### Учёт ошибок

- Учитываются настроенные HTTP-коды, ошибки транспорта и таймауты, включая чтение тела.
- Используется исходный статус backend до изменений в Couper.
- Отказ breaker возвращает `circuit_breaker_open`, по умолчанию HTTP `503`.
- Исходный HTTP `503` от backend учитывается в пороге, но сам не запускает этот обработчик.

## Пример: основной и резервный backend

- Основной backend: порог — три ошибки, пауза — 30 секунд.
- Резервный backend: отдельный порог из восьми ошибок.
- При отклонении запроса обработчик возвращает JSON резервного сервиса.

```hcl
settings {
  beta_metrics = true
}

server {
  endpoint "/catalog" {
    proxy {
      backend = "catalog"
    }

    error_handler "circuit_breaker_open" {
      request "reserve" {
        backend = "catalog_reserve"
      }

      response {
        json_body = backend_responses.reserve.json_body
      }
    }
  }
}

definitions {
  backend "catalog" {
    origin = "http://127.0.0.1:9001"
    beta_circuit_breaker {
      failure_threshold = 3
      timeout = "30s"
    }
  }

  backend "catalog_reserve" {
    origin = "http://127.0.0.1:9002"
    beta_circuit_breaker {
      failure_threshold = 8
    }
  }
}
```

### Проверка примера

1. Запустить основной сервис на `9001`: `GET /catalog` возвращает `503`.
2. Запустить резервный сервис на `9002`: `GET /` возвращает JSON.
3. Выполнить три запроса к `/catalog`: ответы основного сервиса — `503`.
4. Повторить запрос до истечения 30 секунд: ответ приходит от резерва.

Без `error_handler` отклонённый запрос получает HTTP `503`.

## Наблюдаемость

| Поле HCL | Значение |
|---|---|
| `backend.circuit_breaker.state` | `closed`, `open`, `half-open`. |
| `backend.circuit_breaker.failure_count` | Число ошибок текущего периода. |

- В `open` счётчик сохраняется; при переходе в `half-open` или `closed` сбрасывается.
- Без breaker объект `backend.circuit_breaker` отсутствует.
- Метрики включаются через `beta_metrics = true`: `/metrics`, порт `9090` по умолчанию.
- См. [справочник метрик](/observation/metrics#circuit-breaker).
