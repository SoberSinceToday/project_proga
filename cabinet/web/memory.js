/* Edit memory from its authorized chat and preview the facts recalled in this scope. */
const memoryPanel = byId("chat-memory");
const memoryEditor = byId("memory-edit");
const memorySearch = byId("memory-search");
const factKinds = { business_rule: "Правило бизнеса", preference: "Предпочтение", agreement: "Договорённость",
  open_question: "Открытый вопрос", context: "Контекст" };

/** Close the editor and clear the previous chat's material before changing context. */
function resetChatMemory() {
  memoryPanel.open = false;
  memoryEditor.reset();
  memorySearch.reset();
  memoryEditor.hidden = true;
  byId("memory-content").hidden = true;
  monitorStatus("memory-status");
  for (const id of ["memory-sources", "memory-facts", "memory-recalled"]) byId(id).replaceChildren();
}

async function memoryAction(view, control, work) {
  control.disabled = true;
  try { await work(); }
  catch (error) {
    if (chatView === view && error.name !== "AbortError") monitorStatus("memory-status", error.message, true);
  } finally { control.disabled = false; }
}

function memoryButton(view, title, action) {
  const control = chatElement("button", title);
  control.type = "button";
  control.className = "quiet";
  control.addEventListener("click", () => memoryAction(view, control, action));
  return control;
}

/** Refresh while background extraction is pending, keeping the latest search in scope. */
async function refreshChatMemory(view) {
  if (!view?.thread?.task_id || chatView !== view || !memoryPanel.open) return;
  clearTimeout(view.memoryTimer);
  const request = Symbol();
  view.memoryRequest = request;
  const query = memorySearch.elements.query.value.trim();
  try {
    const data = query ? await api(`${view.path}/memory/search`, "POST", { query }, view.reads.signal)
      : await api(`${view.path}/memory`, "GET", undefined, view.reads.signal);
    if (chatView !== view || view.memoryRequest !== request || !memoryPanel.open) return;
    byId("memory-content").hidden = false;
    monitorStatus("memory-status", data.pending ? "Оркестратор пересчитывает память…" : "");
    showMemoryRows(view, data);
    if (data.pending) view.memoryTimer = setTimeout(() => refreshChatMemory(view), 2000);
  } catch (error) {
    if (chatView !== view || view.memoryRequest !== request || error.name === "AbortError") return;
    byId("memory-content").hidden = true;
    monitorStatus("memory-status", error.message, true);
  }
}

/** Show fact edits in the source chat and keep recalled facts as a preview. */
function showMemoryRows(view, data) {
  const sourceEdit = (kind, item, text) => [memoryButton(view, "Исправить", () => {
    view.memoryEdit = { path: `${view.path}/memory/${kind}/${item.id}` };
    memoryEditor.elements.text.value = text;
    memoryEditor.hidden = false;
    memoryEditor.elements.text.focus();
  }), memoryButton(view, "Удалить из памяти", async () => {
    const prompt = kind === "sources" ? "Удалить источник и пересчитать связанные факты?" : "Удалить этот факт из памяти?";
    if (!window.confirm(prompt)) return;
    await api(`${view.path}/memory/${kind}/${item.id}`, "DELETE");
    if (chatView === view) {
      view.memoryEdit = null;
      memoryEditor.hidden = true;
      await refreshChatMemory(view);
    }
  })];
  records("memory-sources", data.sources, (item) => ({ text: item.content, actions: sourceEdit("sources", item, item.content) }));
  records("memory-facts", data.facts, (item) => ({ text: `${factKinds[item.kind]} · ${item.text}`, actions: sourceEdit("facts", item, item.text) }));
  records("memory-recalled", data.recalled, (item) => ({ text: `${factKinds[item.kind]} · ${item.text}` }));
}

memoryPanel.addEventListener("toggle", () => {
  const view = chatView;
  if (memoryPanel.open) void refreshChatMemory(view);
  else clearTimeout(view?.memoryTimer);
});
byId("memory-refresh").addEventListener("click", () => void refreshChatMemory(chatView));
byId("memory-finish").addEventListener("click", (event) => {
  const view = chatView;
  if (!view?.thread?.task_id) return;
  void memoryAction(view, event.currentTarget, async () => {
    await api(`${view.path}/memory/finish`, "POST");
    if (chatView === view) await refreshChatMemory(view);
  });
});
byId("memory-cancel").addEventListener("click", () => {
  if (chatView) chatView.memoryEdit = null;
  memoryEditor.hidden = true;
});
memoryEditor.addEventListener("submit", (event) => {
  event.preventDefault();
  const view = chatView;
  if (!view?.memoryEdit) return;
  const { path } = view.memoryEdit;
  const text = memoryEditor.elements.text.value;
  void memoryAction(view, memoryEditor.querySelector("button"), async () => {
    await api(path, "PATCH", { text });
    if (chatView === view) {
      view.memoryEdit = null;
      memoryEditor.hidden = true;
      await refreshChatMemory(view);
    }
  });
});
memorySearch.addEventListener("submit", (event) => {
  event.preventDefault();
  void refreshChatMemory(chatView);
});
