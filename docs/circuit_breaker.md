# Circuit Breaker для backend

## Проблема

- Недоступный upstream продолжает получать запросы.
- Ожидание таймаутов расходует ресурсы шлюза.

## Цели

- Временно прекращать вызовы проблемного backend.
- Автоматически проверять восстановление.
- Поддерживать резервный backend и мониторинг.

## Решение

1. Добавить `beta_circuit_breaker {}` в блок `backend`.
2. Настроить пороги и время восстановления.
3. Настроить fallback через `error_handler "circuit_breaker_open"`.
4. Включить `beta_metrics = true` для Prometheus.

## Техническая информация

| Элемент | Реализация |
|---|---|
| Механизм | `internal/circuitbreaker`: Failsafe-go, синхронизация, поколения допусков. |
| Транспорт | `handler/transport/circuit_breaker.go`: обёртка `RoundTripper`. |
| Допуск | До Rate Limiter; повторная проверка перед исходящим вызовом. |
| Отмена до вызова | Освобождает резерв без записи результата. |
| Результат | Ошибочный статус учитывается сразу; допустимый ответ с телом — после чтения или закрытия с учётом таймаута. |
| Health checks | Работают независимо от breaker. |
| Отклонение | `circuit_breaker_open`, по умолчанию HTTP `503`. |
| HCL | `backend.circuit_breaker.state`, `backend.circuit_breaker.failure_count`. |
| Метрики | Состояние, число открытий и время в состояниях. |

### Состояния

- `closed`: запросы разрешены; порог последовательных ошибок открывает breaker.
- `open`: запросы отклоняются; после паузы первый запрос запускает проверку.
- `half-open`: ограниченное число проб за весь период; порог успехов закрывает breaker, первая ошибка открывает повторно.
- Результаты предыдущего поколения игнорируются.

### Проверка

```powershell
go test ./internal/circuitbreaker
go test ./config ./handler/transport ./server ./telemetry -run CircuitBreaker
```

## Ссылки

- [Настройки и пример fallback](website/content/configuration/block/circuit_breaker.md).
- [Метрики](website/content/observation/metrics.md#circuit-breaker).
- [Требования и результаты проверки](../specs/requirements-audit.md).
