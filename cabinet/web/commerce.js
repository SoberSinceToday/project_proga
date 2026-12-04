/* Buyer storefront, assigned employee queue and owner payment overview. */
const orderStates = { awaiting_payment: "Ждёт оплаты", processing: "В обработке", completed: "Выполнен", cancelled: "Отменён" };
const paymentStates = { pending: "Ожидает оплаты", reconciling: "Проверяем результат", paid: "Оплачен", cancelled: "Отменён", failed: "Ошибка" };
const commercePicker = byId("commerce-project");
const orderMessageForm = byId("order-message");
let commerceBusiness = null;
let commerceProject = null;

/** Load the new effective role and discard data from the previous business or role. */
function mountCommerce(business, projectHint = null) {
  commerceBusiness?.reads.abort();
  commerceProject?.reads.abort();
  commerceBusiness = null;
  commerceProject = null;
  byId("commerce").hidden = !business;
  byId("order-detail").hidden = true;
  byId("commerce-store").hidden = true;
  byId("commerce-catalogue").replaceChildren();
  byId("order-list").replaceChildren();
  commercePicker.replaceChildren();
  if (!business) return;
  const view = { id: business.id, path: `/api/businesses/${business.id}`, reads: new AbortController() };
  commerceBusiness = view;
  monitorStatus("commerce-status", "Загрузка…");
  void (async () => {
    try {
      view.profile = await api(`${view.path}/commerce`, "GET", undefined, view.reads.signal);
      if (commerceBusiness !== view) return;
      const { role, projects } = view.profile;
      const heading = byId("commerce-title");
      heading.textContent = { owner: "Заказы и платежи", buyer: "Магазин", employee: "Очередь сотрудника" }[role];
      heading.dataset.help = {
        owner: "Проверьте оплату, назначьте сотрудника или ответьте покупателю.",
        buyer: "Выберите сертификат, оплатите заказ и найдите код сертификата в карточке заказа.",
        employee: "Откройте назначенный вам заказ, чтобы проверить статус и ответить покупателю.",
      }[role];
      byId("orders-title").textContent = { owner: "Заказы бизнеса", buyer: "Мои заказы", employee: "Назначенные заказы" }[role];
      byId("commerce-project-field").hidden = role === "buyer" && projects.length <= 1;
      commercePicker.replaceChildren(...projects.map(({ id, name }) => new Option(name, id)));
      if (projects.some(({ id }) => id === projectHint)) commercePicker.value = projectHint;
      chooseCommerceProject();
      if (location.hash === "#commerce") byId("commerce").scrollIntoView();
    } catch (error) {
      if (commerceBusiness === view && error.name !== "AbortError") monitorStatus("commerce-status", error.message, true);
    }
  })();
}

/** Scope all order and catalogue reads to the selected project. */
function chooseCommerceProject() {
  commerceProject?.reads.abort();
  commerceProject = null;
  byId("order-detail").hidden = true;
  byId("commerce-store").hidden = true;
  byId("commerce-catalogue").replaceChildren();
  byId("order-list").replaceChildren();
  const id = commercePicker.value;
  if (!id || !commerceBusiness?.profile) {
    monitorStatus("commerce-status", "Нет доступных проектов.");
    return;
  }
  const { profile } = commerceBusiness;
  const view = { id, path: `${commerceBusiness.path}/projects/${id}`, profile,
    reads: new AbortController(), keys: new Map() };
  commerceProject = view;
  byId("commerce-store").hidden = profile.role !== "buyer";
  void loadCommerce(view);
}

/** Leave the local catalogue available when the order service is unavailable. */
async function loadCommerce(view) {
  const { role, configured, can_checkout } = view.profile;
  const notice = role === "buyer" && !can_checkout ? "Оформление заказов в этом магазине пока недоступно."
    : !configured ? "Заказы пока недоступны. Подключите сервис заказов." : "";
  monitorStatus("commerce-status", notice || "Загрузка…");
  const requests = [];
  if (view.profile.role === "buyer") requests.push(loadCatalogue(view));
  if (view.profile.configured) requests.push(loadOrderList(view));
  const results = await Promise.allSettled(requests);
  if (commerceProject !== view) return;
  const failed = results.find((result) => result.status === "rejected");
  const error = role === "buyer" ? "Не удалось загрузить каталог или заказы. Попробуйте обновить страницу."
    : failed?.reason.message;
  monitorStatus("commerce-status", failed ? error : notice, Boolean(failed));
}

/** Keep a command ID for a failed attempt and release it after acknowledgement. */
async function orderCommand(view, name, path, method, data) {
  const key = view.keys.get(name) || crypto.randomUUID();
  view.keys.set(name, key);
  const response = await api(path, method, data, undefined, key);
  view.keys.delete(name);
  return response;
}

async function orderAction(view, control, statusId, fn) {
  if (commerceProject !== view) return;
  control.disabled = true;
  monitorStatus(statusId);
  try { await fn(); }
  catch (error) {
    if (commerceProject === view && error.name !== "AbortError") {
      const message = view.profile.role === "buyer" && error.status >= 500
        ? "Сейчас не удалось выполнить действие с заказом. Попробуйте ещё раз позже."
        : error.message;
      monitorStatus(statusId, message, true);
    }
  } finally { control.disabled = false; }
}

function orderButton(view, title, action, statusId = "order-status") {
  const button = chatElement("button", title);
  button.type = "button";
  button.className = "quiet";
  button.addEventListener("click", () => orderAction(view, button, statusId, action));
  return button;
}

async function loadCatalogue(view) {
  const items = await api(`${view.path}/storefront`, "GET", undefined, view.reads.signal);
  if (commerceProject !== view) return;
  records("commerce-catalogue", items, (item) => {
    const description = chatElement("p", item.content);
    const buy = orderButton(view, "Оформить заказ", async () => {
      const order = await orderCommand(view, `create:${item.id}`, `${view.path}/orders`, "POST", { catalogue_id: item.id });
      if (commerceProject !== view) return;
      await loadOrderList(view);
      await openOrder(view, order.id);
    }, "commerce-status");
    return { text: `${item.title} · ${money.format(item.amount_minor / 100)}`,
      actions: view.profile.can_checkout ? [description, buy] : [description] };
  });
}

async function loadOrderList(view) {
  const orders = await api(`${view.path}/orders`, "GET", undefined, view.reads.signal);
  if (commerceProject !== view) return;
  records("order-list", [...orders].sort((a, b) => Date.parse(b.created_at) - Date.parse(a.created_at)), (order) => ({
    text: `${order.title} · ${orderStates[order.status]}${order.test ? " · Тестовый" : ""}`,
    actions: [orderButton(view, "Открыть заказ", () => openOrder(view, order.id), "commerce-status")],
  }));
}

/** Keep both detail reads tied to the same selection, even if responses arrive out of order. */
async function openOrder(view, id) {
  if (commerceProject !== view) return;
  const selection = { id, path: `${view.path}/orders/${id}` };
  view.order = selection;
  orderMessageForm.reset();
  byId("order-detail").hidden = false;
  byId("order-summary").replaceChildren();
  byId("order-messages").replaceChildren();
  orderMessageForm.hidden = true;
  monitorStatus("order-status", "Загрузка заказа…");
  try {
    const value = await api(selection.path, "GET", undefined, view.reads.signal);
    if (commerceProject !== view || view.order !== selection) return;
    renderOrder(view, selection, value);
    await loadOrderMessages(view, selection);
    if (commerceProject === view && view.order === selection) monitorStatus("order-status");
  } catch (error) {
    if (commerceProject === view && view.order === selection && error.name !== "AbortError") monitorStatus("order-status", error.message, true);
  }
}

function renderOrder(view, selection, order) {
  const box = byId("order-summary");
  box.replaceChildren(helpHeading(order.title, "В карточке видны сумма и статус этого заказа."),
    chatElement("p", `${orderStates[order.status]} · ${money.format(order.amount_minor / 100)}${order.test ? " · Тестовый заказ" : ""}`));
  if (order.payment) {
    box.append(chatElement("p", `Платёж · ${paymentStates[order.payment.status]}`));
    if (order.payment.reason) box.append(chatElement("p", order.payment.reason));
    if (order.payment.id) box.append(chatElement("p", `Идентификатор платежа ${order.payment.id}`));
  }
  const actions = chatElement("div");
  actions.className = "actions";
  const { role } = view.profile;
  if (role === "buyer") {
    const command = (title, action) => orderButton(view, title, async () => {
      await orderCommand(view, `${selection.id}:${action}`, `${selection.path}/payment/${action}`, "POST");
      if (commerceProject === view && view.order === selection) {
        await openOrder(view, selection.id);
        await loadOrderList(view);
      }
    });
    const checkout = view.profile.demo_mode ? null : monitorLink("Перейти к оплате", order.payment?.checkout_url);
    if (checkout) actions.append(checkout);
    if (!order.payment && order.status === "awaiting_payment") {
      actions.append(command(view.profile.demo_mode ? "Начать тестовую оплату" : "Получить ссылку на оплату", "start"));
    }
    if (["pending", "reconciling"].includes(order.payment?.status)) {
      actions.append(command(view.profile.demo_mode ? "Подтвердить тестовую оплату" : "Проверить оплату", "reconcile"));
    }
    if (order.certificate) {
      const code = chatElement("p", "Код сертификата ");
      code.append(chatElement("code", order.certificate.code));
      box.append(code);
    }
  }
  if (role === "owner") {
    appendAssignment(box, view, selection, order);
    if (order.payment?.trace_id) actions.append(orderButton(view, "Открыть трейс платежа",
      () => openProjectTrace(view.id, order.payment.trace_id, order.id)));
  }
  if (actions.childElementCount) box.append(actions);
}

function appendAssignment(box, view, selection, order) {
  const label = chatElement("label", "Назначенный сотрудник");
  const team = chatElement("select");
  team.replaceChildren(new Option("Без назначения", ""), ...view.profile.employees.map(({ id, email }) => new Option(email, id)));
  team.value = order.employee_id || "";
  label.append(team);
  const button = orderButton(view, "Сохранить назначение", async () => {
    const employee = team.value || null;
    await orderCommand(view, `${selection.id}:assign:${employee}`, `${selection.path}/assignee`, "PUT", { employee_id: employee });
    if (commerceProject === view && view.order === selection) await openOrder(view, selection.id);
  });
  box.append(label, button);
}

/** Display messages as plain text with server-side role attribution. */
async function loadOrderMessages(view, selection) {
  const items = await api(`${selection.path}/messages`, "GET", undefined, view.reads.signal);
  if (commerceProject !== view || view.order !== selection) return;
  records("order-messages", items, (message) => ({
    text: `${roleLabels[message.role]} · ${monitorDate(new Date(message.created_at * 1000))}`,
    actions: [chatElement("p", message.text)],
  }));
  orderMessageForm.hidden = false;
}

commercePicker.addEventListener("change", chooseCommerceProject);
byId("commerce-refresh").addEventListener("click", (event) => {
  const view = commerceProject;
  if (!view) return;
  void orderAction(view, event.currentTarget, "commerce-status", async () => {
    await loadCommerce(view);
    if (view.order) await openOrder(view, view.order.id);
  });
});
orderMessageForm.addEventListener("submit", (event) => {
  event.preventDefault();
  const view = commerceProject;
  const selection = view?.order;
  if (!selection) return;
  const text = orderMessageForm.elements.text.value;
  if (selection.draft?.text !== text) selection.draft = { text, id: crypto.randomUUID() };
  void orderAction(view, orderMessageForm.querySelector("button"), "order-status", async () => {
    await api(`${selection.path}/messages/${selection.draft.id}`, "PUT", { text });
    if (commerceProject === view && view.order === selection) {
      selection.draft = null;
      orderMessageForm.reset();
      await loadOrderMessages(view, selection);
    }
  });
});
