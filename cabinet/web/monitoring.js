/* Project-scoped releases, schedules, incidents and telemetry views. */
const monitorJobs = { health: "Проверка доступности", error_review: "Проверка ошибок", agent_task: "Задача агенту", backup: "Резервная копия" };
const monitorStates = { queued: "В очереди", running: "Выполняется", succeeded: "Успешно", failed: "Ошибка", skipped: "Пропущен",
  diagnose: "Диагностика", recover: "Восстановление", verify: "Проверка после восстановления", resolved: "Устранён", escalated: "Требует внимания" };
const monitorForm = byId("schedule-editor");
const traceForm = byId("trace-search");
const projectPicker = byId("monitor-project");
let monitoringBusiness = null;
let projectView = null;

/** Use the schedule's own timezone for executing and displaying its slots. */
function monitorDate(value, timezone) {
  if (!value) return "—";
  return new Intl.DateTimeFormat("ru-RU", { dateStyle: "short", timeStyle: "medium", timeZone: timezone }).format(new Date(value));
}

function monitorStatus(id, text = "", error = false) {
  const node = byId(id);
  node.textContent = text;
  node.classList.toggle("error", error);
}

/** Keep outbound navigation limited to full HTTP(S) links from the service. */
function monitorLink(title, value) {
  if (!value) return null;
  try {
    const url = new URL(value);
    if (!["http:", "https:"].includes(url.protocol) || url.username || url.password) return null;
    const link = chatElement("a", title);
    link.href = url.href;
    link.target = "_blank";
    link.rel = "noopener noreferrer";
    return link;
  } catch { return null; }
}

/** Switch businesses together with the existing owner settings view. */
function mountProjectMonitoring(business, projects = []) {
  monitoringBusiness = business;
  projectPicker.replaceChildren(...projects.map(({ id, name }) => new Option(name, id)));
  if (business) {
    try {
      const saved = sessionStorage.getItem(`ukassa-project:${business.id}`);
      if (projects.some(({ id }) => id === saved)) projectPicker.value = saved;
    } catch { /* The first project remains selected. */ }
  }
  selectMonitoringProject();
}

/** Cancel reads from the old project and empty all project-specific details. */
function selectMonitoringProject() {
  projectView?.reads.abort();
  projectView = null;
  for (const id of ["release-current", "schedule-list", "schedule-status", "schedule-history", "incident-list",
    "incident-status", "incident-detail", "trace-result"]) monitorStatus(id);
  traceForm.reset();
  resetScheduleEditor();
  const id = projectPicker.value;
  if (!monitoringBusiness || !id) return;
  try { sessionStorage.setItem(`ukassa-project:${monitoringBusiness.id}`, id); } catch { /* Optional display state. */ }
  projectView = { id, path: `/api/businesses/${monitoringBusiness.id}/projects/${id}`,
    reads: new AbortController(), runKeys: new Map() };
  void refreshMonitoring(projectView);
}

/** Load the three independent panels without hiding available data when a peer is down. */
async function refreshMonitoring(view) {
  const requests = [
    ["releases/current", "release-current", showRelease, null],
    ["schedules", "schedule-status", showSchedules, "schedule-list"],
    ["incidents", "incident-status", showIncidents, "incident-list"],
  ];
  await Promise.all(requests.map(async ([path, statusId, render, list]) => {
    monitorStatus(statusId, "Загрузка…");
    try {
      const data = await api(`${view.path}/${path}`, "GET", undefined, view.reads.signal);
      if (projectView === view) {
        monitorStatus(statusId);
        render(view, data);
      }
    } catch (error) {
      if (projectView !== view || error.name === "AbortError") return;
      if (list) byId(list).replaceChildren();
      if (path === "releases/current" && error.status === 404) {
        monitorStatus(statusId, "Проект ещё не зарегистрирован в инфраструктуре.");
      } else {
        monitorStatus(statusId, error.message, true);
      }
    }
  }));
}

function showRelease(view, value) {
  if (!value.release_id) {
    monitorStatus("release-current", "У проекта пока нет текущего релиза.");
    return;
  }
  const container = byId("release-current");
  const state = value.healthy ? "Доступен" : value.running ? "Проверка доступности не пройдена" : "Остановлен";
  container.replaceChildren(chatElement("p", `Версия ${value.release_id} · ${state}`));
  const link = monitorLink("Открыть опубликованный проект", value.url);
  if (link) container.append(link);
  const entry = new URL("/", location.origin);
  entry.searchParams.set("business", monitoringBusiness.id);
  entry.searchParams.set("project", view.id);
  entry.hash = "commerce";
  const storefront = chatElement("a", "Открыть заказы проекта в ЛК");
  storefront.href = entry.href;
  const entryLine = chatElement("p");
  entryLine.append(storefront);
  container.append(entryLine);
}

/** Run one command and suppress late feedback after a project switch. */
async function monitorAction(view, control, statusId, command) {
  if (!view || projectView !== view) return;
  control.disabled = true;
  monitorStatus(statusId);
  try { await command(); }
  catch (error) {
    if (projectView === view && error.name !== "AbortError") monitorStatus(statusId, error.message, true);
  } finally { control.disabled = false; }
}

function monitorButton(view, title, statusId, action) {
  const control = chatElement("button", title);
  control.type = "button";
  control.className = "quiet";
  control.addEventListener("click", () => monitorAction(view, control, statusId, action));
  return control;
}

function showSchedules(view, rows) {
  records("schedule-list", rows, ({ schedule, last, next_at }) => {
    const { spec, id } = schedule;
    const path = `${view.path}/schedules/${id}`;
    const action = (title, fn) => monitorButton(view, title, "schedule-status", fn);
    const update = async (method, tail) => {
      await api(`${path}${tail}`, method);
      if (projectView === view) await refreshMonitoring(view);
    };
    return {
      text: `${spec.name} · ${monitorJobs[spec.kind]} · ${spec.cron} (${spec.timezone}) · ${spec.enabled ? `Ближайший ${monitorDate(next_at, spec.timezone)}` : "На паузе"}${last ? ` · Последний запуск: ${monitorStates[last.status]}` : ""}`,
      actions: [action("Редактировать", () => editSchedule(view, schedule)),
        action(spec.enabled ? "Пауза" : "Возобновить", () => update("POST", `/enabled?enabled=${!spec.enabled}`)),
        action("Запустить сейчас", async () => {
          const key = view.runKeys.get(id) || crypto.randomUUID();
          view.runKeys.set(id, key);
          await api(`${path}/runs`, "POST", undefined, undefined, key);
          view.runKeys.delete(id);
          if (projectView === view) await showScheduleHistory(view, schedule);
        }), action("История запусков", () => showScheduleHistory(view, schedule)),
        action("В архив", async () => {
          if (window.confirm(`Перенести «${spec.name}» в архив?`)) await update("DELETE", "");
        })],
    };
  });
}

async function showScheduleHistory(view, schedule) {
  const pending = Symbol();
  view.history = pending;
  const rows = await api(`${view.path}/schedules/${schedule.id}/runs`, "GET", undefined, view.reads.signal);
  if (projectView !== view || view.history !== pending) return;
  const box = byId("schedule-history");
  box.replaceChildren(helpHeading(`История · ${schedule.spec.name}`, "Здесь видны запуски расписания и результаты каждого запуска."));
  const list = chatElement("ul");
  list.className = "records";
  for (const run of rows) {
    const row = chatElement("li", `${monitorDate(run.due, schedule.spec.timezone)} · ${monitorStates[run.status]}`);
    if (run.result) row.append(chatElement("p", run.result));
    row.append(monitorButton(view, "Открыть трейс", "schedule-status", () => openProjectTrace(view.id, run.trace_id)));
    list.append(row);
  }
  box.append(rows.length ? list : chatElement("p", "Запусков пока нет."));
}

function updateScheduleFields() {
  const isAgent = monitorForm.elements.kind.value === "agent_task";
  byId("schedule-request").hidden = !isAgent;
  monitorForm.elements.request.required = isAgent;
}

function resetScheduleEditor() {
  monitorForm.reset();
  monitorForm.elements.timezone.value = Intl.DateTimeFormat().resolvedOptions().timeZone || "Europe/Moscow";
  byId("schedule-editor-title").textContent = "Создать расписание";
  byId("schedule-cancel").hidden = true;
  if (projectView) {
    projectView.editing = null;
    projectView.create = null;
    projectView.fromChat = false;
  }
  updateScheduleFields();
}

function editSchedule(view, { id, spec }) {
  view.editing = id;
  view.fromChat = false;
  for (const field of ["name", "cron", "timezone", "kind", "miss", "overlap", "request"]) {
    monitorForm.elements[field].value = spec[field] ?? "";
  }
  monitorForm.elements.enabled.checked = spec.enabled;
  byId("schedule-editor-title").textContent = "Редактировать расписание";
  byId("schedule-cancel").hidden = false;
  updateScheduleFields();
  monitorForm.elements.name.focus();
}

function showIncidents(view, rows) {
  records("incident-list", [...rows].sort((a, b) => Date.parse(b.next_at) - Date.parse(a.next_at)), (incident) => ({
    text: `${monitorStates[incident.phase]} · Версия ${incident.release_id} · Попыток: ${incident.attempts} · Повторных алертов: ${incident.repeats}`,
    actions: [monitorButton(view, "Открыть инцидент", "incident-status", () => showIncident(view, incident.id))],
  }));
}

function appendTraceLinks(box, links) {
  const buttons = chatElement("div");
  buttons.className = "actions";
  for (const [kind, title] of [["grafana", "Открыть Grafana"], ["langsmith", "Открыть LangSmith"]]) {
    const link = monitorLink(title, links?.[kind]);
    if (link) buttons.append(link);
  }
  if (buttons.childElementCount) box.append(buttons);
}

async function showIncident(view, id) {
  view.incident = id;
  const result = await api(`${view.path}/incidents/${id}`, "GET", undefined, view.reads.signal);
  if (projectView !== view || view.incident !== id) return;
  const { incident, links, release } = result;
  const box = byId("incident-detail");
  box.replaceChildren(helpHeading(monitorStates[incident.phase], "Статус показывает, идёт ли восстановление и удалось ли подтвердить результат."),
    chatElement("p", `Версия ${incident.release_id}`));
  if (incident.owner_action) box.append(chatElement("p", incident.owner_action));
  if (incident.events.length) {
    const list = chatElement("ul");
    for (const type of incident.events) list.append(chatElement("li", type));
    box.append(list);
  }
  box.append(monitorButton(view, "Трейс инцидента", "incident-status", () => openProjectTrace(view.id, incident.trace_id)));
  appendTraceLinks(box, links);
  if (incident.release_trace_id) {
    box.append(monitorButton(view, "Трейс релиза", "incident-status", () => openProjectTrace(view.id, incident.release_trace_id)));
    appendTraceLinks(box, release);
  }
}

/** Resolve a project requested by the chat without retaining the previous project's data. */
function showProject(projectId) {
  if (projectView?.id === projectId) return projectView;
  if (![...projectPicker.options].some(({ value }) => value === projectId)) return null;
  projectPicker.value = projectId;
  selectMonitoringProject();
  return projectView;
}

/** Prepare a recurring agent task from the chat's saved request for the owner's review. */
function scheduleChatTask(projectId, request) {
  const view = showProject(projectId);
  if (!view) return;
  resetScheduleEditor();
  view.fromChat = true;
  monitorForm.elements.kind.value = "agent_task";
  monitorForm.elements.request.value = request;
  updateScheduleFields();
  monitorForm.scrollIntoView();
  monitorForm.elements.name.focus({ preventScroll: true });
}

/** Reuse the trace view from a project, incident, schedule or chat event. */
async function openProjectTrace(projectId, trace, orderId) {
  const view = showProject(projectId);
  if (!view) return;
  const id = trace.trim();
  const request = Symbol();
  view.trace = request;
  traceForm.elements.trace_id.value = id;
  byId("observability").scrollIntoView();
  monitorStatus("trace-result", "Загрузка трейса…");
  try {
    const filter = orderId ? `?order_id=${encodeURIComponent(orderId)}` : "";
    const result = await api(`${view.path}/diagnostics/${encodeURIComponent(id)}${filter}`, "GET", undefined, view.reads.signal);
    if (projectView !== view || view.trace !== request) return;
    const box = byId("trace-result");
    box.replaceChildren(helpHeading(`Трейс ${id}`, "В трейсе собраны события одной задачи, оплаты или инцидента."));
    appendTraceLinks(box, result.links);
    const list = chatElement("ol");
    list.className = "records";
    for (const entry of result.events) {
      list.append(chatElement("li", `${monitorDate(entry.occurred_at)} · ${entry.type} · ${entry.outcome}${entry.duration_ms ? ` · ${entry.duration_ms} мс` : ""}`));
    }
    box.append(list);
  } catch (error) {
    if (projectView === view && view.trace === request && error.name !== "AbortError") monitorStatus("trace-result", error.message, true);
  }
}

projectPicker.addEventListener("change", selectMonitoringProject);
byId("monitor-refresh").addEventListener("click", (event) => {
  const view = projectView;
  void monitorAction(view, event.currentTarget, "release-current", () => refreshMonitoring(view));
});
byId("schedule-cancel").addEventListener("click", resetScheduleEditor);
monitorForm.elements.kind.addEventListener("change", updateScheduleFields);
monitorForm.addEventListener("submit", (event) => {
  event.preventDefault();
  const view = projectView;
  const spec = Object.fromEntries(new FormData(monitorForm));
  spec.enabled = monitorForm.elements.enabled.checked;
  spec.request = spec.kind === "agent_task" ? spec.request : null;
  const identity = view?.editing;
  void monitorAction(view, monitorForm.querySelector("button"), "schedule-status", async () => {
    const signature = JSON.stringify(spec);
    if (!identity && view.create?.signature !== signature) view.create = { signature, key: crypto.randomUUID() };
    const tail = identity ? `schedules/${identity}` : view.fromChat ? "chat/schedules" : "schedules";
    await api(`${view.path}/${tail}`, identity ? "PUT" : "POST", spec,
      undefined, view.create?.key);
    if (projectView === view) {
      resetScheduleEditor();
      await refreshMonitoring(view);
    }
  });
});
traceForm.addEventListener("submit", (event) => {
  event.preventDefault();
  if (projectView) void openProjectTrace(projectView.id, traceForm.elements.trace_id.value);
});
