---
title: 'Метрики'
weight: 2
slug: 'metrics'
---

# Метрики {#metrics}

- [Prometheus](#prometheus)
- [Circuit Breaker](#circuit-breaker)
- [Панель Grafana](#grafana-dashboard)
- [Предварительный просмотр](#preview)
- [Для разработчиков](#developers)

Поддержка метрик находится на стадии [бета-тестирования](/getting-started/beta-features). Основные метрики уже можно собирать напрямую из Couper.

## Prometheus

В Couper есть встроенный экспортёр [Prometheus](https://prometheus.io/). В блоке [`settings`](/configuration/block/settings) можно настроить порт и метку `service_name`. Когда экспортёр включён, для сбора метрик используется порт `9090` по умолчанию.

## Circuit Breaker {#circuit-breaker}

После включения `beta_metrics` экспортёр публикует эти показатели для backend с настроенным [Circuit Breaker](/configuration/block/circuit_breaker).

| Метрика | Метки | Значение |
|---|---|---|
| `couper_backend_circuit_breaker_state` | `backend_name`, `state` | `1` для текущего состояния, `0` для остальных. |
| `couper_backend_circuit_breaker_openings_total` | `backend_name` | Число переходов в `open`, включая повторные открытия после отказа в `half-open`. |
| `couper_backend_circuit_breaker_state_duration_seconds_total` | `backend_name`, `state` | Накопленное время в состоянии, включая время с последнего перехода до сбора метрик. |

Отклонённый запрос в `open` не увеличивает счётчик открытий. Счётчики относятся к текущему экземпляру backend и начинаются заново при его создании.

## Панель Grafana {#grafana-dashboard}

Готовую панель Couper можно импортировать в Grafana из файла [grafana.json](https://github.com/coupergateway/couper/blob/master/grafana.json). При необходимости выбери свой Prometheus в качестве источника данных.

Если не хватает настроек, начни [обсуждение](https://github.com/coupergateway/couper/discussions). Если панель ведёт себя неожиданно или показывает некорректные значения, создай [задачу](https://github.com/coupergateway/couper/issues).

## Предварительный просмотр {#preview}

![Панель Grafana](/img/grafana.png)

## Для разработчиков {#developers}

Для работы над метриками или панелью Grafana запусти окружение командой `make docker-telemetry`.
