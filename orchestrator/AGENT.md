# AGENT.md — оркестратор

Пакет реализует [ТЗ разработчика 1](../ТЗ/01-orchestrator.md) и центральную часть [ТЗ памяти и ресурсов](../ТЗ/06-agent-memory.md). Глобальные правила разработки описаны в [Agent.md](../Agent.md).

| Модуль | Ответственность |
| --- | --- |
| models, workflow | Контракты задач и ролей, граф зависимостей, переходы при смене плана и приёмке релиза |
| store, worker | PostgreSQL, локальный режим SQLite, упорядоченные события, сохранение операций, диспетчер и сверка после перезапуска |
| adapters, api | Приватный API, контекст ЛК, исполнение ролей через OpenClaw и операции инфраструктуры |
| memory | Сжатие чата при 70% доступного контекста, извлечение долговременных фактов, хранение источников и изоляция по бизнесу и клиенту |
| resources | Реестр версий хранилищ, skills и tools, проверка перед активацией, отключение и повторное подключение проверенной версии |

## Запуск

Python 3.11+. Из корня установить зависимости и запустить один экземпляр диспетчера на базу.

```powershell
python -m pip install -r orchestrator/requirements.txt
python -m uvicorn orchestrator.api:application --factory --host 127.0.0.1 --port 8090
```

| Переменная | Назначение |
| --- | --- |
| ORCHESTRATOR_DATABASE_URL | Асинхронный PostgreSQL URL вида postgresql+psycopg://user:password@host/db. Для локальной разработки допустим sqlite+aiosqlite:///orchestrator/local.db. |
| ORCHESTRATOR_GATEWAY_TOKEN | Секрет для авторизованного шлюза ЛК. Шлюз проверяет владельца, бизнес, клиента, разрешение на проект и право операции перед проксированием. |
| ORCHESTRATOR_PEER_TOKEN | Секрет межсервисных запросов от оркестратора. |
| ORCHESTRATOR_CABINET_URL, ORCHESTRATOR_EXECUTOR_URL, ORCHESTRATOR_MONITORING_URL | Приватные базовые URL сервисов, отвечающих за контекст бизнеса, выполнение операций и сопровождение. |
| OPENCLAW_MJS, OPENCLAW_NODE | На Windows указать путь к openclaw.mjs, опционально путь к Node. На Linux по умолчанию вызывается openclaw из PATH. |
| OPENCLAW_AGENT_PLANNER, OPENCLAW_AGENT_ARCHITECT, OPENCLAW_AGENT_DEVELOPER, OPENCLAW_AGENT_TESTER, OPENCLAW_AGENT_AUDITOR | Идентификаторы настроенных ролей Gateway. По умолчанию planner, architect, developer, tester, auditor. Для ролей с инструментами Gateway должен выделять проекту изолированное окружение. |
| ORCHESTRATOR_LLM_PROVIDER, ORCHESTRATOR_LLM_MODEL | Провайдер и модель ролей Gateway. Провайдер по умолчанию openrouter. Модель можно унаследовать из настроек профиля роли. |
| OPENROUTER_API_KEY или ORCHESTRATOR_LLM_API_KEY | Секрет интерфейса модели памяти. Для ролей учётные данные настраиваются в Gateway. |
| ORCHESTRATOR_MEMORY_MODEL, ORCHESTRATOR_LLM_URL | Модель памяти с поддержкой JSON и совместимый адрес. По умолчанию адрес https://openrouter.ai/api/v1. При настроенном ключе модель обязательна. |
| ORCHESTRATOR_CONTEXT_WINDOW, ORCHESTRATOR_OUTPUT_RESERVE, ORCHESTRATOR_TOKEN_ENCODING | Размер окна, резерв ответа и кодировка используемой модели. Значения по умолчанию 16384, 2048 и o200k_base. |
| ORCHESTRATOR_MEMORY_RETENTION_DAYS | Срок использования долговременных фактов, по умолчанию 90 дней. |
| ORCHESTRATOR_PARALLEL, ORCHESTRATOR_ROLE_RPC_BYTES | Число независимых операций и предел размера команды Gateway. По умолчанию 8 и 100000 байт на Linux или 25000 на Windows. |

Исполнение ролей заменяется через RoleRuntime, извлечение памяти — через MemoryModel. Провайдер можно поменять в конфигурации Gateway и через совместимый API памяти. [Gateway OpenClaw](https://docs.openclaw.ai/cli/gateway/query) · [OpenRouter в OpenClaw](https://docs.openclaw.ai/openrouter) · [OpenRouter Chat Completions](https://openrouter.ai/docs/api/api-reference/chat/send-chat-completion-request)

## Контракты для интеграции

Архитектор учитывает [формат манифеста выпуска и проб HTTPS](../infrastructure/AGENT.md). В поток событий оркестратора пишется метрика сжатия чата без данных диалога. Её читает [сервис сопровождения](../operations/AGENT.md).

- **ЛК.** Приватный API с Bearer-токеном и подтверждённым сервером X-Business-Id. При создании задачи требуются X-Actor-Id и JSON с project_id и request. Idempotency-Key рекомендуется для повторов; mode принимает release или sandbox. По GET /tasks/{id} доступен снимок с last_event. GET /tasks/{id}/events?after=N&limit=100 отдаёт события с большим номером. POST по суффиксам /clarify, /connections, /stop и /verify изменяют состояние. /connections принимает event_id, key и reference в формате UUID только для идентификаторов, значение подключения остаётся в хранилище ЛК.
- **Контекст.** GET {ORCHESTRATOR_CABINET_URL}/context получает параметры business_id, project_id и actor_id. Ответ BusinessContext содержит разрешённые sources, ссылки connections и список допустимых resource_permissions. Подставлять во входы модели только источники, доступные соответствующему бизнесу.
- **Чаты.** При создании задачи с chat_id и опциональным client_id её запрос добавляется в историю. Остальные видимые реплики ЛК передаёт через PUT /chats/{id}/messages с UUID сообщения и ролью. Для клиентского чата заголовок X-Client-Id соответствует client_id. POST /chats/{id}/finish ставит завершение в очередь извлечения. GET /chats/{id}/memory?query=… выбирает факты других чатов по тому же бизнесу и разрешённому клиенту. PATCH или DELETE /chats/{id}/messages/{message_id} сбрасывают производные данные изменённого чата. ЛК передаёт текст для модели после проверки доступа и удаления секретов. Срок хранения исходных сообщений задаёт контур бизнеса.
- **Исполнитель и сопровождение.** PUT {service}/operations/{uuid} принимает action и параметры операции. GET возвращает сохранённый результат или 404 до первого приёма. DELETE идемпотентно прекращает выполняемую операцию. Повторный PUT с тем же UUID и входом не должен повторять эффект. monitor направляется разработчику 5, остальные действия разработчику 4. Результат ExecutionResult содержит status и применимые artifact, expires_at, release_id, url, checks, monitoring_id или capability_id. Акт приёмки verify содержит результаты всех критериев из запроса.
- **Ресурсы.** Планировщик предлагает ResourceSpec в этапе. Оркестратор сверяет запрошенные права с профилем бизнеса. prepare_resource собирает артефакт и возвращает passing checks для каждого заявленного критерия. activate_resource выдаёт предназначенный данному проекту capability_id; исполнитель проверяет права проекта и доступность ресурса при вызове. disable_resource отключает новые вызовы. GET /projects/{id}/resources отдаёт версии. PUT /projects/{id}/resources/{id}/enabled?enabled=false отключает версию, enabled=true подключает проверенную версию. Для отката отключить текущую и подключить предыдущую. Если операция ещё выполняется, повторить тот же запрос для сверки.
- **Остановка и сверка.** Диспетчер перестаёт создавать новые работы после stop, а подтверждённые внешние результаты сохраняются событиями. При неопределённом ответе Gateway сначала проверяется исходный runId. Если результат недоступен после лимита сверок, /verify возобновляет сверку по тому же ID. Инфраструктурный PUT допускается после подтверждённого GET 404. Успешный выпуск включает проверку уже опубликованной версии и настройку сопровождения. Ошибка проверки запускает откат и новый цикл для затронутых частей.

## Проверка

```powershell
python -m pip install pytest ruff mypy
python -m ruff check orchestrator
python -m mypy orchestrator
python -m pytest -q orchestrator/tests
```

Проверки работают на временной SQLite и воспроизводимых ответах ролей, модели памяти и инфраструктуры. Тест восстановления создаёт новое подключение к тому же файлу БД с сохранёнными попытками, ревизиями плана и внешним ID. Для сквозной проверки на стенде нужны работающий OpenClaw с настроенными ролями, PostgreSQL, модель OpenRouter и реализации контрактов ЛК, инфраструктуры и сопровождения.

После временной ошибки SQLAlchemy при проходе диспетчер продолжает работу на следующем цикле. Незавершённые операции восстанавливаются из сохранённого состояния.
