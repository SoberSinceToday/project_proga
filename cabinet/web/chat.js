/* Restore a stored conversation, then page through the committed task events. */
const taskLabels = { working: "Выполняется", waiting_input: "Требуется ввод", failed: "Ошибка", accepted: "Задача принята", stopped: "Задача остановлена" };
const stageLabels = { queued: "В очереди", waiting_dependency: "Ждёт предыдущие этапы", waiting_agent: "В работе", waiting_input: "Требуется ввод", accepted: "Принят", failed: "Ошибка", stopped: "Остановлен" };
const phaseLabels = { plan: "Планирование", architect: "Проектирование", developer: "Реализация", tester: "Проверка", auditor: "Аудит", repair: "Исправление", sandbox: "Песочница", assemble: "Сборка", publish: "Публикация", verify: "Проверка релиза", rollback: "Откат", monitor: "Подключение сопровождения" };
const eventLabels = { task_created: "Задача создана", context_loaded: "Контекст загружен", context_failed: "Контекст недоступен", operation_started: "Начата операция", plan_versioned: "Обновлено ТЗ", role_completed: "Этап выполнения завершён", operation_failed: "Ошибка операции", input_provided: "Подключение передано", clarification_added: "Принято уточнение", task_stopped: "Задача остановлена", verification_requested: "Запрошена повторная проверка" };
const finalStates = new Set(["accepted", "failed", "stopped"]);
let chatBusiness = null;
let chatView = null;

/** Use plain text for persisted messages, agent outputs and artifact references. */
function chatElement(tag, value) {
  const node = document.createElement(tag);
  if (value !== undefined) node.textContent = value;
  return node;
}

/** Display network and command feedback inside the relevant conversation. */
function chatStatus(message = "", error = false) {
  byId("chat-status").textContent = message;
  byId("chat-status").classList.toggle("error", error);
}

/** End all reads and timers associated with the previous chat. */
function closeChatView() {
  if (chatView) {
    chatView.reads.abort();
    chatView.poll?.abort();
    clearTimeout(chatView.timer);
    clearTimeout(chatView.memoryTimer);
  }
  chatView = null;
}

/** Remember just the opaque selected chat ID in this browser tab. */
function rememberChat(business, id) {
  try {
    if (id === undefined) return sessionStorage.getItem(`ukassa-chat:${business.id}`);
    if (id) sessionStorage.setItem(`ukassa-chat:${business.id}`, id);
    else sessionStorage.removeItem(`ukassa-chat:${business.id}`);
  } catch { /* The same chat can still be opened from the server list. */ }
  return null;
}

/** Reload the list after creating or retrying a request for the active business. */
async function loadChats(business) {
  const entries = await api(business.path, "GET", undefined, business.reads.signal);
  if (chatBusiness !== business) return [];
  const list = byId("chat-list");
  list.replaceChildren();
  for (const entry of entries) {
    const item = chatElement("li");
    const caption = entry.request.length > 86 ? `${entry.request.slice(0, 86)}…` : entry.request;
    item.append(chatButton(caption, () => openThread(business, entry.id)));
    item.firstChild.setAttribute("data-chat", entry.id);
    list.append(item);
  }
  markChatSelection();
  return entries;
}

function markChatSelection() {
  for (const control of byId("chat-list").querySelectorAll("button")) {
    if (control.dataset.chat === chatView?.id) control.setAttribute("aria-current", "true");
    else control.removeAttribute("aria-current");
  }
}

/** Mount the chat area only after owner settings have been loaded for a business. */
function mountBusinessChat(business, projects = [], connections = [], members = []) {
  closeChatView();
  chatBusiness?.reads.abort();
  chatBusiness = null;
  if (!business) return;
  const clients = members.filter(({ role }) => role === "buyer");
  const scope = { id: business.id, path: `/api/businesses/${business.id}/chats`, projects, connections, clients, reads: new AbortController() };
  chatBusiness = scope;
  byId("chat-list").replaceChildren();
  byId("chat-create").elements.project_id.replaceChildren(...projects.map(({ id, name }) => new Option(name, id)));
  byId("chat-create").elements.client_id.replaceChildren(new Option("Общая память бизнеса", ""),
    ...clients.map(({ id, email }) => new Option(email, id)));
  byId("chat-create").elements.request.value = "";
  byId("chat-thread").hidden = true;
  byId("chat-create").hidden = true;
  chatStatus("Загрузка чатов…");
  void (async () => {
    try {
      const entries = await loadChats(scope);
      if (chatBusiness !== scope || chatView) return;
      const last = entries.find(({ id }) => id === rememberChat(scope)) || entries[0];
      if (last) await openThread(scope, last.id);
      else showNewChat(scope);
    } catch (error) {
      if (chatBusiness === scope && error.name !== "AbortError") {
        showNewChat(scope);
        chatStatus(error.message, true);
      }
    }
  })();
}

/** Open a fresh request while preserving previously saved conversations in the list. */
function showNewChat(business) {
  closeChatView();
  rememberChat(business, null);
  markChatSelection();
  byId("chat-thread").hidden = true;
  byId("chat-create").hidden = false;
  chatStatus();
}

/** Read the stored messages independently of orchestrator availability. */
async function openThread(business, id) {
  if (chatBusiness !== business) return;
  closeChatView();
  const view = { business, id, path: `${business.path}/${id}`, reads: new AbortController(),
    events: [], after: 0, snapshot: null, wait: 1500 };
  chatView = view;
  rememberChat(business, id);
  markChatSelection();
  byId("chat-create").hidden = true;
  byId("chat-thread").hidden = true;
  byId("chat-note").reset();
  resetChatMemory();
  chatStatus("Загрузка переписки…");
  await loadThread(view);
  if (chatView === view && view.thread.task_id) await pollTask(view);
}

async function loadThread(view) {
  const thread = await api(view.path, "GET", undefined, view.reads.signal);
  if (chatView !== view) return;
  view.thread = thread;
  const client = view.business.clients.find(({ id }) => id === thread.client_id);
  byId("chat-memory-scope").textContent = client ? `Память клиента · ${client.email}` : "Общая память бизнеса";
  const messages = byId("chat-messages");
  const rows = [thread.request, ...thread.notes.map((note) => note.text)].map((text) => {
    const row = chatElement("li");
    row.append(chatElement("p", text));
    return row;
  });
  thread.notes.forEach((note, index) => {
    if (!note.sent) rows[index + 1].append(chatButton("Повторить отправку", () => sendNote(view, note.id, note.text)));
  });
  messages.replaceChildren(...rows);
  byId("chat-thread").hidden = false;
  byId("chat-resubmit").hidden = Boolean(thread.task_id);
  byId("chat-memory").hidden = !thread.task_id;
  byId("chat-task").hidden = !view.snapshot;
  chatStatus(thread.task_id ? "" : "Запрос сохранён. Оркестратор ещё не подтвердил запуск.");
}

/** Poll only for this thread. Advance the cursor only after receiving the actual events. */
async function pollTask(view) {
  if (chatView !== view) return;
  clearTimeout(view.timer);
  view.poll?.abort();
  const request = new AbortController();
  view.poll = request;
  try {
    const { snapshot, events } = await api(`${view.path}/state?after=${view.after}`, "GET", undefined, request.signal);
    if (chatView !== view || view.poll !== request) return;
    const fresh = events.filter(({ sequence }) => sequence > view.after);
    if (fresh.length) {
      view.after = fresh.at(-1).sequence;
      view.events.push(...fresh);
    }
    const changed = view.snapshot?.last_event !== snapshot.last_event;
    view.snapshot = snapshot;
    view.wait = 1500;
    if (view.reconnecting) chatStatus();
    view.reconnecting = false;
    renderTask(view, changed, fresh.length > 0);
    const pending = view.after < snapshot.last_event;
    if (pending || !finalStates.has(snapshot.status)) {
      view.timer = setTimeout(() => pollTask(view), pending ? 0 : view.wait);
    }
  } catch (error) {
    if (chatView !== view || view.poll !== request || error.name === "AbortError") return;
    if ([401, 403, 404].includes(error.status)) {
      chatStatus(error.message, true);
      return;
    }
    view.reconnecting = true;
    chatStatus("Связь с оркестратором потеряна. Повторяем подключение…", true);
    view.wait = Math.min(view.wait * 2, 15000);
    view.timer = setTimeout(() => pollTask(view), view.wait);
  }
}

/** Expose public HTTP(S) evidence as links and keep internal references readable as text. */
function evidenceReference(reference, projectPath, label = "Открыть доказательство") {
  const sandbox = /^sandbox:([0-9a-f]{32})$/i.exec(reference);
  if (sandbox) {
    const link = chatElement("a", label);
    link.href = `${projectPath}/sandboxes/${sandbox[1]}/log`;
    link.target = "_blank";
    link.rel = "noopener noreferrer";
    return link;
  }
  try {
    const url = new URL(reference);
    if (["https:", "http:"].includes(url.protocol)) {
      const link = chatElement("a", label);
      link.href = url.href;
      link.target = "_blank";
      link.rel = "noopener noreferrer";
      return link;
    }
  } catch { /* Artifact references can be names rather than URLs. */ }
  return chatElement("code", reference);
}

function renderPlan(planNode, snapshot, projectPath) {
  const expanded = new Set([...planNode.querySelectorAll("details[open]")].map((node) => node.dataset.entry));
  planNode.replaceChildren();
  if (!snapshot.plan) return;
  planNode.append(helpHeading(`ТЗ · версия ${snapshot.plan_version}`, "Откройте этап, чтобы увидеть его условия приёмки и результаты проверки."),
    chatElement("p", snapshot.plan.goal));
  const sandbox = snapshot.delivery?.sandbox?.artifact || snapshot.last_delivery?.sandbox?.artifact;
  if (sandbox) planNode.append(evidenceReference(sandbox, projectPath, "Открыть журнал песочницы"));
  const stageMap = new Map(snapshot.stages.map((stage) => [stage.id, stage]));
  const releaseChecks = snapshot.delivery?.verification?.checks ?? [];
  for (const spec of snapshot.plan.stages) {
    const stage = stageMap.get(spec.id);
    if (!stage) continue;
    const details = chatElement("details");
    details.dataset.entry = spec.id;
    details.open = expanded.has(spec.id);
    details.append(chatElement("summary", `${spec.goal} · ${stageLabels[stage.state] || stage.state}`));
    details.append(chatElement("p", `${phaseLabels[stage.phase] || stage.phase} · попытка ${stage.attempt}`));
    if (spec.requires.length) details.append(chatElement("p", `После этапов ${spec.requires.map((id) => snapshot.plan.stages.find((item) => item.id === id)?.goal || id).join(", ")}`));
    const criteria = chatElement("ul");
    for (const criterion of spec.criteria) {
      const evidence = releaseChecks.find((check) => check.criterion_id === criterion.id)
        || stage.test?.checks.find((check) => check.criterion_id === criterion.id);
      const item = chatElement("li");
      item.append(chatElement("strong", criterion.expected), chatElement("p", criterion.check));
      if (evidence) {
        item.append(chatElement("p", `${evidence.passed ? "Проверка пройдена" : "Проверка не пройдена"} · ${evidence.observed}`),
          evidenceReference(evidence.reference, projectPath));
      }
      criteria.append(item);
    }
    details.append(criteria);
    planNode.append(details);
  }
}

function renderInputs(view) {
  const panel = byId("task-inputs");
  const signature = JSON.stringify([view.id, view.snapshot.plan_version, view.snapshot.pending_inputs, view.business.connections]);
  if (panel.dataset.inputs === signature) return;
  panel.dataset.inputs = signature;
  view.inputEvents ||= new Map();
  panel.replaceChildren();
  for (const input of view.snapshot.pending_inputs) {
    const form = chatElement("form");
    form.method = "post";
    form.addEventListener("submit", (event) => event.preventDefault());
    form.append(chatElement("strong", input.prompt));
    const saved = chatElement("select");
    const compatible = view.business.connections.filter(({ kind }) => !input.kind || kind === input.kind);
    if (compatible.length) {
      const label = chatElement("label", "Сохранённое подключение");
      saved.replaceChildren(...compatible.map(({ kind, label: name }) =>
        new Option(`${kind === "model" ? "Модель" : "Магазин"} · ${name}`, kind)));
      label.append(saved);
      form.append(label, chatButton("Передать подключение", async () => {
        const key = `saved:${input.key}:${saved.value}`;
        const eventId = view.inputEvents.get(key) || crypto.randomUUID();
        view.inputEvents.set(key, eventId);
        await api(`${view.path}/connections`, "POST", { key: input.key, kind: saved.value, event_id: eventId });
        view.inputEvents.delete(key);
        await pollTask(view);
      }));
    }
    form.append(protectedFields(view, input));
    panel.append(form);
  }
}

/** Use one protected input event across failed requests and never persist the raw key in the browser. */
function protectedFields(view, input) {
  const details = chatElement("details");
  const heading = chatElement("summary", "Ввести новое подключение");
  heading.dataset.help = "Сохраните ключ для бизнеса. В задачу передаётся только ссылка на подключение.";
  details.append(heading);
  addHeadingHelp(heading);
  const kindLabel = chatElement("label", "Тип подключения");
  const kind = chatElement("select");
  const types = input.kind ? [input.kind] : ["model", "shop"];
  kind.replaceChildren(...types.map((value) => new Option(value === "model" ? "Модель OpenRouter" : "Тестовый магазин ЮKassa", value)));
  kindLabel.append(kind);
  const identityLabel = chatElement("label");
  const identity = chatElement("input");
  identity.maxLength = 200;
  identity.autocomplete = "off";
  const secretLabel = chatElement("label", "Секретный ключ");
  const secret = chatElement("input");
  secret.type = "password";
  secret.maxLength = 4096;
  secret.autocomplete = "new-password";
  secretLabel.append(secret);
  const updateLabel = () => identityLabel.replaceChildren(document.createTextNode(kind.value === "model" ? "Идентификатор модели" : "ID магазина"), identity);
  kind.addEventListener("change", updateLabel);
  updateLabel();
  details.append(kindLabel, identityLabel, secretLabel, chatButton("Сохранить ключ и продолжить", async () => {
    if (!identity.value.trim() || !secret.value) throw new Error("Укажите идентификатор и ключ подключения");
    const key = `protected:${input.key}:${kind.value}`;
    const eventId = view.inputEvents.get(key) || crypto.randomUUID();
    view.inputEvents.set(key, eventId);
    const connection = kind.value === "model"
      ? { kind: "model", model: identity.value, api_key: secret.value }
      : { kind: "shop", shop_id: identity.value, secret_key: secret.value };
    secret.value = "";
    await api(`${view.path}/protected-input`, "POST", { key: input.key, event_id: eventId, connection });
    view.inputEvents.delete(key);
    const label = connection.kind === "model" ? connection.model : connection.shop_id;
    view.business.connections = [...view.business.connections.filter((item) => item.kind !== connection.kind), { kind: connection.kind, label }];
    await pollTask(view);
  }));
  return details;
}

/** Preserve historical versions and concrete reasons alongside the latest task state. */
function renderTaskEvent(entry) {
  const phase = entry.data.activity || entry.data.phase || entry.data.action;
  const text = [eventLabels[entry.type] || entry.type, phaseLabels[phase] || phase, entry.stage_id,
    entry.attempt != null ? `попытка ${entry.attempt}` : null].filter(Boolean).join(" · ");
  const listItem = chatElement("li", `${new Date(entry.occurred_at).toLocaleTimeString("ru-RU")} · ${text}`);
  const { plan, version, reason, report } = entry.data;
  if (plan && Number.isInteger(version)) {
    const detail = chatElement("details");
    detail.append(chatElement("summary", `ТЗ · версия ${version}`), chatElement("p", plan.goal), chatElement("p", plan.rationale));
    const list = chatElement("ul");
    for (const stage of plan.stages || []) {
      const stageItem = chatElement("li", stage.goal);
      for (const criterion of stage.criteria || []) stageItem.append(chatElement("p", `${criterion.expected} · ${criterion.check}`));
      list.append(stageItem);
    }
    detail.append(list);
    listItem.append(detail);
  }
  if (typeof reason === "string") listItem.append(chatElement("p", reason));
  if (typeof report?.rationale === "string") listItem.append(chatElement("p", report.rationale));
  return listItem;
}

function renderTask(view, changed, freshEvents) {
  const { snapshot } = view;
  byId("chat-task").hidden = false;
  byId("task-state").textContent = taskLabels[snapshot.status] || snapshot.status;
  const info = [];
  if (snapshot.progress != null) info.push(`Этапы приняты на ${snapshot.progress}%`);
  const recent = view.events.at(-1);
  const active = snapshot.delivery?.action || snapshot.stages.find((item) => item.state === "waiting_agent")?.phase
    || (recent?.type === "operation_started" ? recent.data.activity : null);
  if (active && snapshot.status === "working") info.push(phaseLabels[active] || active);
  if (recent) info.push(`Последнее событие ${new Date(recent.occurred_at).toLocaleTimeString("ru-RU")}`);
  if (snapshot.error) info.push(snapshot.error);
  byId("task-activity").textContent = info.join(" · ");
  byId("task-stop").hidden = finalStates.has(snapshot.status);
  byId("task-verify").hidden = !["accepted", "failed"].includes(snapshot.status);
  byId("task-trace").hidden = !recent?.trace_id;
  byId("chat-note").hidden = snapshot.status === "stopped";
  if (changed) {
    renderPlan(byId("task-plan"), snapshot, `/api/businesses/${view.business.id}/projects/${view.thread.project_id}`);
    renderInputs(view);
  }
  if (changed || freshEvents) {
    byId("task-events").replaceChildren(...view.events.toReversed().map(renderTaskEvent));
  }
}

/** Keep command failures visible and avoid updates after switching conversations. */
async function chatAction(control, action) {
  const started = chatBusiness;
  control.disabled = true;
  try {
    await action();
  } catch (error) {
    if (chatBusiness === started && error.name !== "AbortError") chatStatus(error.message, true);
  } finally {
    control.disabled = false;
  }
}

function chatButton(label, action) {
  const element = chatElement("button", label);
  element.type = "button";
  element.className = "quiet";
  element.addEventListener("click", () => chatAction(element, action));
  return element;
}

async function submitThread(business, id, data) {
  const origin = chatView;
  try {
    await api(`${business.path}/${id}`, "PUT", data);
  } catch (error) {
    const saved = await loadChats(business);
    if (chatView === origin && saved.some((thread) => thread.id === id)) await openThread(business, id);
    throw error;
  }
  await loadChats(business);
  if (chatView === origin) await openThread(business, id);
}

async function sendNote(view, id, text) {
  try {
    await api(`${view.path}/notes/${id}`, "PUT", { text });
    if (chatView === view) byId("chat-note").reset();
  } finally {
    if (chatView === view) {
      await loadThread(view);
      const confirmed = view.thread.notes.some((note) => note.id === id);
      if (confirmed) byId("chat-note").reset();
      await pollTask(view);
    }
  }
}

byId("new-chat").addEventListener("click", () => showNewChat(chatBusiness));
byId("chat-create").addEventListener("submit", (event) => {
  event.preventDefault();
  const form = event.currentTarget;
  const business = chatBusiness;
  const data = Object.fromEntries(new FormData(form));
  data.client_id ||= null;
  void chatAction(form.querySelector("button"), () => submitThread(business, crypto.randomUUID(), data));
});
byId("chat-resubmit").addEventListener("click", (event) => {
  const { business, thread, id } = chatView;
  const { request, project_id, mode, client_id } = thread;
  void chatAction(event.currentTarget, () => submitThread(business, id, { request, project_id, mode, client_id }));
});
byId("chat-note").addEventListener("submit", (event) => {
  event.preventDefault();
  const form = event.currentTarget;
  const { text } = Object.fromEntries(new FormData(form));
  const view = chatView;
  void chatAction(form.querySelector("button"), () => sendNote(view, crypto.randomUUID(), text));
});
byId("task-trace").addEventListener("click", () => {
  const trace = chatView?.events.at(-1)?.trace_id;
  if (trace) void openProjectTrace(chatView.thread.project_id, trace);
});
byId("task-schedule").addEventListener("click", () => {
  if (chatView?.thread) scheduleChatTask(chatView.thread.project_id, chatView.thread.request);
});
for (const command of ["stop", "verify"]) {
  byId(`task-${command}`).addEventListener("click", (event) => {
    const view = chatView;
    if (command === "stop" && !window.confirm("Остановить выполнение задачи?")) return;
    void chatAction(event.currentTarget, async () => {
      await api(`${view.path}/commands/${command}`, "POST");
      await pollTask(view);
    });
  });
}
