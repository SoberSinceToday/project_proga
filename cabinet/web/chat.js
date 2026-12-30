const byId = id => document.getElementById(id)
const form = document.querySelector("form")
const input = byId("prompt")
let task = location.hash.slice(1)
let timer
let lastEvent
const modal = document.querySelector("dialog")
const labels = {accepted:"Выпущен", working:"В работе", waiting_input:"Жду уточнения", failed:"Ошибка", stopped:"Остановлен"}

function openDialog(help) {
  byId("guide").hidden = !help
  byId("list").hidden = help
  byId("heading").textContent = help ? "Как это работает?" : "Мои проекты"
  modal.showModal()
}

byId("help").onclick = () => openDialog(true)
byId("close").onclick = () => modal.close()
byId("sample").onclick = () => {
  if (!input.value.trim()) input.value = "Создай сайт и Telegram-бота для цветочной мастерской. Покажи цены на букеты, добавь контакт для заказа и запусти проект в Docker."
  input.focus()
}
byId("projects").onclick = async () => {
  const list = byId("list")
  list.textContent = "Загружаю проекты…"
  openDialog(false)
  try {
    const response = await fetch("/studio")
    if (!response.ok) throw Error()
    const items = await response.json()
    list.textContent = items.length ? "" : "Здесь появятся ваши диалоги с агентом."
    for (const project of items) {
      const link = document.createElement("a")
      const status = document.createElement("small")
      link.href = "#" + project.id
      link.onclick = () => modal.close()
      status.textContent = labels[project.status]
      link.append(project.title.slice(0, 90), status)
      list.append(link)
    }
  } catch {
    list.textContent = "Список недоступен. Проверьте подключение и откройте его снова."
  }
}
window.addEventListener("hashchange", () => location.reload())

function showThread() {
  document.body.classList.add("active")
  byId("intro").hidden = byId("examples").hidden = true
  document.querySelector("aside").hidden = false
}

function message(author, value) {
  const item = document.createElement("p")
  const label = document.createElement("small")
  label.textContent = author
  item.className = author === "Вы" ? "me" : ""
  item.append(label, value)
  byId("history").append(item)
}

const phases = {architect:"Проектирование", developer:"Создание", tester:"Тестирование",
  auditor:"Аудит", accepted:"Проверено", failed:"Ошибка", repair:"Исправление"}
const delivery = {sandbox:"Тесты в Docker", assemble:"Подготовка образа", publish:"Запуск контейнера",
  verify:"Проверка сайта и бота", monitor:"Проверка доступности", rollback:"Откат"}

function display({request, notes, state, question}) {
  showThread()
  byId("error").textContent = state.error || ""
  if (state.status === "working") timer = setTimeout(refresh, 500)
  if (state.last_event === lastEvent) return
  lastEvent = state.last_event
  const waiting = state.status === "waiting_input"
  const done = state.status === "accepted"
  byId("history").replaceChildren()
  message("Вы", request)
  for (const note of notes) {
    message("Агент", question)
    message("Вы", note)
  }
  if (waiting) message("Агент", state.pending_inputs[0].prompt)
  if (done) message("Агент", "Сайт и бот запущены в Docker. Проверил страницу и ответ на /price. Откройте сайт или протестируйте диалог с ботом.")
  byId("new").hidden = state.status === "working"
  form.hidden = !waiting
  byId("prompt").placeholder = "Название; предложение и цена; контакт"
  input.setAttribute("aria-label", "Ваш ответ")
  byId("status").textContent = done ? "Работает локально" : waiting ? "Жду уточнения" :
    state.status === "failed" ? "Ошибка" : delivery[state.delivery?.action] || "Работаю над проектом"
  byId("steps").replaceChildren()
  for (const stage of state.stages) {
    const item = document.createElement("li")
    item.textContent = stage.id === "site" ? "Сайт мастерской" : "Telegram-бот"
    const status = document.createElement("small")
    status.textContent = waiting ? "Ожидает данных" : phases[stage.phase]
    item.append(status)
    byId("steps").append(item)
  }
  byId("links").hidden = !done
  if (done) {
    const url = state.delivery.release.url
    byId("site").href = url
    byId("bot").href = new URL("/bot", url)
  }
}

async function refresh() {
  const id = task
  try {
    const response = await fetch("/studio/" + id)
    if ([404,422].includes(response.status)) {
      byId("error").textContent = "Проект не найден. Откройте «Мои проекты» или создайте новый."
      byId("new").hidden = false
      return
    }
    if (!response.ok) throw Error()
    const data = await response.json()
    if (task === id) display(data)
  } catch {
    byId("error").textContent = "Связь прервана. Повторяю запрос."
    timer = setTimeout(refresh, 1500)
  }
}

form.onsubmit = async event => {
  event.preventDefault()
  const text = input.value.trim()
  if (!text) return
  byId("send").disabled = true
  try {
    const response = await fetch("/studio" + (task ? "/" + task : ""), {
      method:"POST", headers:{"Content-Type":"application/json"}, body:JSON.stringify({text})
    })
    if (!response.ok) throw Error()
    task = (await response.json()).id
    history.replaceState(null, "", "#" + task)
    input.value = ""
    form.hidden = true
    await refresh()
  } catch {
    byId("error").textContent = "Не удалось отправить. Повторите попытку."
  } finally {
    byId("send").disabled = false
  }
}
byId("new").onclick = () => {
  clearTimeout(timer)
  location.href = "/"
}
if (task) {
  showThread()
  form.hidden = true
  refresh()
}
