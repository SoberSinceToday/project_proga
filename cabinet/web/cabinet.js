/* Same-origin cabinet client. The server independently checks every selected business. */
const byId = (id) => document.getElementById(id);
const roleLabels = { owner: "Владелец", employee: "Сотрудник", buyer: "Покупатель" };
const sourceLists = { document: "documents", catalogue: "catalogue", rule: "rules" };
const money = new Intl.NumberFormat("ru-RU", { style: "currency", currency: "RUB" });
const sourceForm = byId("source");
const entryLink = new URLSearchParams(location.search);
let identity = null;
let selected = null;
let editing = null;
let revision = 0;

/** Send only validated form data to the same-origin API and surface actionable errors. */
async function api(path, method = "GET", body, signal, commandKey) {
  const headers = { "X-Cabinet-Request": "1" };
  if (commandKey) headers["Idempotency-Key"] = commandKey;
  if (body !== undefined) headers["Content-Type"] = "application/json";
  let response;
  try {
    response = await fetch(path, { method, headers, body: JSON.stringify(body), signal });
  } catch (error) {
    if (error.name === "AbortError") throw error;
    throw new Error("Не удалось связаться с кабинетом. Проверьте подключение и повторите попытку.");
  }
  if (response.status === 204) return null;
  // The proxy can return an HTML or text error page even though the API normally sends JSON.
  const type = response.headers.get("Content-Type")?.split(";")[0].trim();
  const result = type === "application/json" ? await response.json().catch(() => undefined) : undefined;
  if (response.ok && result !== undefined) return result;
  const messages = { 401: "Войдите в личный кабинет.", 403: "У вас нет доступа к этому разделу.", 404: "Страница или запись недоступна." };
  const fallback = response.status >= 500 || response.ok
    ? "Кабинет временно недоступен. Повторите попытку позже."
    : messages[response.status] || "Не удалось выполнить запрос. Повторите попытку.";
  const error = new Error(typeof result?.detail === "string" && result.detail ? result.detail : fallback);
  error.status = response.status;
  throw error;
}

/** Update the live status area using text only. */
function status(message = "", isError = false) {
  byId("status").textContent = message;
  byId("status").classList.toggle("error", isError);
}

/** Make one form or button temporarily unavailable while its command is running. */
async function run(control, action) {
  control.disabled = true;
  status();
  try {
    await action();
  } catch (error) {
    if (error.status === 401 && identity) await refreshIdentity();
    status(error.message, true);
  } finally {
    control.disabled = false;
  }
}

/** Bind a form to a typed command builder while preserving normal browser validation. */
function onSubmit(id, action) {
  const form = byId(id);
  form.addEventListener("submit", (event) => {
    event.preventDefault();
    const fields = Object.fromEntries(new FormData(form));
    run(form.querySelector("button"), () => action(fields, form));
  });
}

/** Build a button with plain-text content and an explicit click action. */
function button(text, action) {
  const element = document.createElement("button");
  element.type = "button";
  element.className = "quiet";
  element.textContent = text;
  element.addEventListener("click", () => run(element, action));
  return element;
}

/** Render rows and their commands without interpreting business data as markup. */
function records(id, items, describe) {
  const list = byId(id);
  list.replaceChildren();
  for (const item of items) {
    const { text, actions = [] } = describe(item);
    const row = document.createElement("li");
    row.textContent = text;
    if (actions.length) {
      const bar = document.createElement("div");
      bar.className = "actions";
      bar.append(...actions);
      row.append(bar);
    }
    list.append(row);
  }
  if (!items.length) {
    const empty = document.createElement("li");
    empty.className = "muted";
    empty.textContent = "Пока нет записей";
    list.append(empty);
  }
}

/** Rebuild the business switcher from authenticated memberships. */
function renderBusinesses() {
  const nav = byId("businesses");
  nav.replaceChildren();
  for (const business of identity.businesses) {
    const entry = button(business.name, () => selectBusiness(business));
    if (business.id === selected?.id) entry.setAttribute("aria-current", "true");
    nav.append(entry);
  }
}

/** Restore only a business still visible to this account in the current session. */
function businessPreference(businessId) {
  if (!identity) return null;
  const key = `ukassa-business:${identity.actor_id}`;
  try {
    if (businessId) sessionStorage.setItem(key, businessId);
    return sessionStorage.getItem(key);
  } catch { return null; }
}

/** Restore the signed-in workspace or show the sign-in form after expiration. */
async function refreshIdentity(preferred = selected?.id) {
  try {
    identity = await api("/api/session");
  } catch (error) {
    if (error.status !== 401) throw error;
    identity = null;
  }
  byId("account").hidden = !identity;
  byId("workspace").hidden = !identity;
  byId("sign-in").hidden = Boolean(identity);
  if (!identity) {
    await selectBusiness(null);
    return;
  }
  byId("identity").textContent = identity.email;
  byId("demo-mode").hidden = !identity.demo_mode;
  byId("new-business").hidden = !identity.can_create_business;
  byId("installation").hidden = !identity.installation_admin;
  byId("installation-link").hidden = !identity.installation_admin;
  if (!identity.installation_admin) {
    byId("installation").open = false;
    byId("installation-services").replaceChildren();
  }
  const remembered = businessPreference();
  await selectBusiness(identity.businesses.find((item) => item.id === preferred)
    || identity.businesses.find((item) => item.id === remembered) || identity.businesses[0] || null);
}

/** Change active business and discard late responses from the previous selection. */
async function selectBusiness(business) {
  const request = ++revision;
  selected = business;
  mountBusinessChat(null);
  mountProjectMonitoring(null);
  mountCommerce(null);
  byId("settings").hidden = true;
  byId("limited").hidden = true;
  byId("business-audit").open = false;
  byId("audit-list").replaceChildren();
  if (!identity) return;
  if (business) businessPreference(business.id);
  renderBusinesses();
  resetEditor();
  for (const id of ["model", "shop", "new-project", "new-member"]) byId(id).reset();
  byId("business-title").textContent = business?.name || "Настройки бизнеса";
  if (business) mountCommerce(business, entryLink.get("business") === business.id ? entryLink.get("project") : null);
  if (!business || business.role !== "owner") {
    byId("limited-text").textContent = business ? `Тестовый просмотр · ${roleLabels[business.role]}`
      : identity.can_create_business ? "Добавьте бизнес, чтобы настроить каталог и приём заказов."
      : "У вашей учётной записи пока нет доступа к бизнесу.";
    byId("limited-text").hidden = Boolean(business && !identity.test_role);
    byId("exit-test").hidden = !identity.test_role;
    byId("limited").hidden = Boolean(business && !identity.test_role);
    return;
  }
  const data = await api(`/api/businesses/${business.id}/settings`);
  if (request === revision) {
    renderSettings(business, data);
    byId("settings").hidden = false;
    mountProjectMonitoring(business, data.projects);
    mountBusinessChat(business, data.projects, data.connections, data.members);
  }
}

/** Render source lists, visible connection state and limited test identities. */
function renderSettings(business, data) {
  const model = data.connections.find((item) => item.kind === "model");
  const shop = data.connections.find((item) => item.kind === "shop");
  showSetupSteps(data);
  byId("model-state").textContent = model ? `Сохранена модель ${model.label}` : "Модель ещё не настроена";
  byId("shop-state").textContent = shop ? `Сохранён магазин ${shop.label}` : "Магазин ещё не настроен";
  byId("model").elements.model.value = model?.label || "";
  byId("shop").elements.shop_id.value = shop?.label || "";
  renderSources(business, data.sources);
  records("members", data.members, (member) => ({
    text: `${member.email} · ${roleLabels[member.role]}`,
    actions: member.role === "owner" ? [] : [button("Открыть в тестовой роли", async () => {
      await api(`/api/businesses/${business.id}/test-role`, "POST", { member_id: member.id });
      await refreshIdentity(business.id);
    })],
  }));
}

/** Update the lists without remounting other cabinet sections. */
function renderSources(business, sources) {
  for (const [kind, id] of Object.entries(sourceLists)) {
    records(id, sources.filter((source) => source.kind === kind), (source) => ({
      text: kind === "catalogue" ? `${source.title} · ${money.format(source.amount_minor / 100)}${source.active ? "" : " · скрыта"}` : source.title,
      actions: [button("Редактировать", () => editSource(source)), button("Удалить", async () => {
        if (!window.confirm(`Удалить «${source.title}»?`)) return;
        await updateSources(business, `sources/${source.id}`, "DELETE", undefined, source.id === editing);
      })],
    }));
  }
}

/** Guide the owner through settings while keeping saved steps available to edit. */
function showSetupSteps(data) {
  const steps = [
    ["model", "Модель OpenRouter", data.connections.some(({ kind }) => kind === "model")],
    ["shop", "Тестовый магазин ЮKassa", data.connections.some(({ kind }) => kind === "shop")],
    ...[["document", "Документы"], ["catalogue", "Каталог"], ["rule", "Правила"]].map(([kind, title]) =>
      [kind, title, data.sources.some((item) => item.kind === kind && (kind !== "catalogue" || item.active))]),
  ];
  const open = (id) => {
    if (["model", "shop"].includes(id)) {
      byId(id).querySelector("input").focus();
    } else {
      resetEditor();
      sourceForm.elements.kind.value = id;
      sourceFields();
      sourceForm.elements.title.focus();
    }
  };
  records("setup-steps", steps, ([id, title, saved]) => ({ text: `${title} · ${saved ? "Сохранено" : "Ожидает настройки"}`,
    actions: [button(saved ? "Изменить" : "Настроить", () => open(id))] }));
  const next = steps.find(([, , saved]) => !saved);
  byId("setup-next").hidden = !next;
  byId("setup-next").onclick = next ? () => open(next[0]) : null;
}

/** Read the scoped audit log only while the owner has its section open. */
async function loadBusinessAudit() {
  const business = selected;
  if (business?.role !== "owner") return;
  byId("audit-status").textContent = "Загрузка журнала…";
  try {
    const audit = await api(`/api/businesses/${business.id}/audit`);
    if (selected !== business || !byId("business-audit").open) return;
    const names = { "test_role.enter": "Вход в тестовую роль", "test_role.exit": "Выход из тестовой роли",
      "order.create": "Создан заказ", "order.assign": "Назначен сотрудник", "order.message": "Отправлено сообщение",
      "payment.start": "Запрошена оплата", "payment.reconcile": "Проверен платёж" };
    records("audit-list", audit, (row) => ({ text: [new Date(row.at * 1000).toLocaleString("ru-RU"),
      names[row.action] || row.action, row.actor_email || row.actor_id,
      row.test ? `тестовая роль ${roleLabels[row.role]} (${row.effective_email || row.effective_id})` : roleLabels[row.role],
      row.target].filter(Boolean).join(" · ") }));
    byId("audit-status").textContent = "";
  } catch (error) {
    if (selected === business) byId("audit-status").textContent = error.message;
  }
}

/** Keep installation liveness separate from business-scoped diagnostics. */
async function loadInstallation() {
  const actor = identity?.actor_id;
  const refresh = byId("installation-refresh");
  const list = byId("installation-services");
  const status = byId("installation-status");
  if (!identity?.installation_admin || refresh.disabled) return;
  refresh.disabled = true;
  list.replaceChildren();
  status.textContent = "Проверяем доступность служб…";
  try {
    const health = await api("/api/installation/health");
    if (identity?.actor_id !== actor || !identity.installation_admin) return;
    const names = { cabinet: "Личный кабинет", orchestrator: "Задачи агента", executor: "Публикация проектов",
      operations: "Мониторинг проектов", payments: "Заказы и платежи" };
    const labels = { available: "Доступно", unavailable: "Нет ответа", unconfigured: "Не подключено" };
    records("installation-services", Object.entries(names), ([key, name]) => ({ text: `${name} · ${labels[health?.[key]] || "Нет данных"}` }));
    status.textContent = identity.demo_mode ? "Локальная проверка. Заказы и платежи работают в деморежиме." : "";
  } catch (error) {
    if (identity?.actor_id === actor && identity.installation_admin) {
      status.textContent = error.status === 401 ? "Сессия истекла. Войдите в кабинет снова."
        : error.status === 403 ? "У вас нет доступа к состоянию платформы."
        : "Не удалось проверить состояние служб. Попробуйте обновить позже.";
    }
  } finally {
    refresh.disabled = false;
  }
}

byId("business-audit").addEventListener("toggle", () => { if (byId("business-audit").open) void loadBusinessAudit(); });
byId("audit-refresh").addEventListener("click", loadBusinessAudit);
byId("installation").addEventListener("toggle", () => { if (byId("installation").open) void loadInstallation(); });
byId("installation-refresh").addEventListener("click", loadInstallation);
byId("installation-link").addEventListener("click", () => { byId("installation").open = true; });

/** Show only the fields applicable to the selected record type. */
function sourceFields() {
  const kind = sourceForm.elements.kind.value;
  byId("file-field").hidden = kind !== "document";
  byId("price-fields").hidden = kind !== "catalogue";
  sourceForm.elements.price.required = kind === "catalogue";
}

/** Reset the editor so records cannot carry over when switching businesses. */
function resetEditor() {
  editing = null;
  sourceForm.reset();
  sourceForm.elements.kind.disabled = false;
  byId("source-title").textContent = "Добавить запись";
  byId("cancel-edit").hidden = true;
  sourceFields();
}

/** Fill the editor with the selected item while keeping its type immutable. */
function editSource(source) {
  resetEditor();
  editing = source.id;
  sourceForm.elements.kind.value = source.kind;
  sourceForm.elements.kind.disabled = true;
  sourceForm.elements.title.value = source.title;
  sourceForm.elements.content.value = source.content;
  if (source.kind === "catalogue") {
    sourceForm.elements.price.value = (source.amount_minor / 100).toFixed(2);
    sourceForm.elements.active.checked = source.active;
  }
  byId("source-title").textContent = "Редактировать запись";
  byId("cancel-edit").hidden = false;
  sourceFields();
  sourceForm.elements.title.focus();
}

/** Save settings against the business selected at submission time. */
async function save(suffix, data, method = "POST") {
  const business = selected;
  if (!business || business.role !== "owner") return;
  await api(`/api/businesses/${business.id}/${suffix}`, method, data);
  if (selected?.id === business.id) await selectBusiness(selected);
  status("Изменения сохранены");
}

/** Refresh only the data and setup lists after a source mutation, keeping the current scroll position. */
async function updateSources(business, path, method, data, resetForm) {
  const opened = revision;
  const base = `/api/businesses/${business.id}`;
  await api(`${base}/${path}`, method, data);
  if (opened !== revision) return;
  const settings = await api(`${base}/settings`);
  if (opened !== revision) return;

  const position = window.scrollY;
  renderSources(business, settings.sources);
  showSetupSteps(settings);
  if (resetForm) resetEditor();
  status(method === "DELETE" ? "Запись удалена" : "Изменения сохранены");
  window.scrollTo({ top: position, behavior: "instant" });
}

onSubmit("login", async (data, form) => {
  try { await api("/api/session", "POST", data); }
  finally { form.elements.password.value = ""; }
  await refreshIdentity(entryLink.get("business") || undefined);
});

byId("logout").addEventListener("click", (event) => run(event.currentTarget, async () => {
  await api("/api/session", "DELETE");
  await refreshIdentity();
}));
byId("exit-test").addEventListener("click", (event) => run(event.currentTarget, async () => {
  await api("/api/session/test-role", "DELETE");
  await refreshIdentity();
}));
onSubmit("new-business", async (data, form) => {
  const created = await api("/api/businesses", "POST", data);
  form.reset();
  await refreshIdentity(created.id);
  status("Бизнес добавлен");
});
onSubmit("new-project", (data) => save("projects", data));
onSubmit("new-member", async (data, form) => {
  form.elements.password.value = "";
  await save("members", data);
});
onSubmit("model", async (data, form) => {
  form.elements.api_key.value = "";
  await save("connections/model", data, "PUT");
});
onSubmit("shop", async (data, form) => {
  form.elements.secret_key.value = "";
  await save("connections/shop", data, "PUT");
});
sourceForm.elements.kind.addEventListener("change", sourceFields);
byId("cancel-edit").addEventListener("click", resetEditor);
byId("file").addEventListener("change", async (event) => {
  const input = event.currentTarget;
  const file = input.files[0];
  const opened = revision;
  if (!file) return;
  try {
    if (!/\.(txt|md)$/i.test(file.name) || file.size > 32000) throw new Error("Выберите небольшой файл .txt или .md");
    const text = new TextDecoder("utf-8", { fatal: true }).decode(await file.arrayBuffer());
    if (text.length > 7900) throw new Error("Максимум 7900 символов в документе");
    if (opened !== revision || input.files[0] !== file) return;
    sourceForm.elements.content.value = text;
    if (!sourceForm.elements.title.value) sourceForm.elements.title.value = file.name.slice(0, 120);
    status("Текст загружен. Сохраните запись");
  } catch (error) {
    if (opened === revision) status(error instanceof TypeError ? "Файл должен быть в кодировке UTF-8" : error.message, true);
  }
});
onSubmit("source", async (fields) => {
  const business = selected;
  if (business?.role !== "owner") return;
  const kind = sourceForm.elements.kind.value;
  const id = editing || crypto.randomUUID();
  const data = { title: fields.title, content: fields.content };
  if (kind === "catalogue") {
    data.amount_minor = Math.round(Number(fields.price) * 100);
    data.active = sourceForm.elements.active.checked;
  }
  await updateSources(business, kind === "catalogue" ? `catalogue/${id}` : `content/${kind}/${id}`, "PUT", data, true);
});

document.addEventListener("DOMContentLoaded", () => {
  refreshIdentity(entryLink.get("business") || undefined).catch((error) => status(error.message, true));
});
