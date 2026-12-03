# AGENT.md — расписания, инциденты и наблюдаемость

Пакет реализует [ТЗ №5](../ТЗ/05-operations.md) и экспорт метаданных использования памяти и ресурсов. Глобальные правила действуют по [Agent.md](../Agent.md).

| Модуль | Ответственность |
| --- | --- |
| models, service | Cron, часовые пояса, история запусков, автоматические задачи, дедупликация алертов и восстановление |
| api, peers | API ЛК и чата, приём событий и Grafana, запросы к оркестратору и исполнителю |
| telemetry | Prometheus, экспорт OpenTelemetry в Tempo и Loki, обезличенные метаданные LangSmith, ссылки трассировки |

## Контракты запусков и инцидентов

- Оркестратор регистрирует опубликованный релиз через `PUT /operations/{uuid}`, action monitor. Сервис сверяет URL и текущее состояние через executor health и добавляет проверки доступности и ошибок по стабильным ID. Повторная регистрация сохраняет изменения расписаний владельцем.
- Кабинет передаёт токен шлюза и проверенные X-Business-Id, X-Actor-Id. Для создания из интерфейса используется `POST /projects/{project}/schedules`, из чата используется `POST /projects/{project}/chat/schedules` с разобранным ScheduleSpec. Опциональный заголовок Idempotency-Key — UUID. PUT редактирует, POST enabled ставит на паузу или возобновляет, POST runs запускает конкретный проход, DELETE архивирует. GET возвращает расписания, последний и следующий запуск или историю.
- Расписание использует пятичастный Cron и IANA timezone. Просроченные слоты обрабатываются по skip, coalesce или replay. Пересечения обрабатываются по skip, queue или parallel. Запуск записывается до продвижения курсора и возобновляется после перезапуска. Плановые agent_task используют тот же ключ идемпотентности при создании задачи в оркестраторе.
- Grafana уведомляет `POST /grafana/alerts` с отдельным Bearer-токеном. Принимаются только availability-алерты зарегистрированного текущего релиза. Старт события и fingerprint различают повтор и новый сбой. Управляющий агент проверяет состояние контейнера и публичный HTTPS, запускает типизированное восстановление по стабильному ID, повторяет исходную проверку и эскалирует после заданного предела. Опциональный классификатор OpenRouter получает только статус, число попыток и агрегат ошибок.
- Проектный список, карточка инцидента и `GET /projects/{project}/diagnostics/{trace_id}` требуют серверной авторизации по бизнесу. Публичные уведомления, названия и цели запросов в экспорт не попадают.

## Наблюдаемость и запуск

На Linux используется [установщик инфраструктуры](../infrastructure/AGENT.md). Для отдельного процесса — `python -m uvicorn operations.api:application --factory --host 127.0.0.1 --port 8092`. Секреты и база берутся из CONTROL_DATABASE_URL, ORCHESTRATOR_PEER_TOKEN, ORCHESTRATOR_GATEWAY_TOKEN и OPERATIONS_ALERT_TOKEN. Адреса peers — ORCHESTRATOR_EXECUTOR_URL и ORCHESTRATOR_URL.

Prometheus забирает `/metrics`. Grafana читает Prometheus и отправляет алерты из поставляемых конфигураций. OTLP endpoint задаётся OPERATIONS_OTLP_URL. Grafana Explore использует OPERATIONS_GRAFANA_URL с datasource UID tempo. При необходимости хостовый Caddy публикует Grafana через OPERATIONS_GRAFANA_HOST. [Правила и webhook Grafana](https://grafana.com/docs/grafana/latest/alerting/configure-notifications/manage-contact-points/integrations/webhook-notifier/)

LANGSMITH_ENDPOINT, LANGSMITH_API_KEY, LANGSMITH_PROJECT и LANGSMITH_RUN_URL_PREFIX включают экспорт связанных model/tool run и ссылки проекта. Для опциональной диагностики задаются OPERATIONS_DIAGNOSIS_MODEL, ORCHESTRATOR_LLM_URL и ORCHESTRATOR_LLM_API_KEY либо OPENROUTER_API_KEY. Любая модель работает через заменяемый интерфейс; реальную команду восстановления выбирает политика сервиса.

Сервис принимает `POST /events` от доверенных сервисов. Вход состоит из разрешённых типов, статуса и идентификаторов бизнеса, проекта, задачи, трейса, релиза, инцидента и заказа. Вызовы MCP передают тип mcp_call или mcp_error и order_id. При регистрации релиза дополнительно читается журнал его задачи через событийный API оркестратора. Экспорт исключает текст сообщений, результаты инструментов, ключи, данные покупателей и значения платежей.

Входное событие MCP может содержать `call_id` с UUID серверной попытки создания или сверки платежа. Сервис сохраняет его для диагностики и экспортирует как `ukassa.call_id`.

## Проверка

```powershell
python -m pip install -r operations/requirements.txt
python -m pytest -q operations/tests
$env:UKASSA_TELEMETRY_TEST='1'
python -m pytest -q operations/tests/test_live_telemetry.py
```

Контрактные тесты покрывают историю после перезапуска, изменение времени, изоляцию, повтор алерта, восстановление, новое происшествие и диагностику MCP. Отдельный Docker-тест запускает Prometheus, Grafana, Loki, Tempo и OTLP Collector в общей тестовой сети.
