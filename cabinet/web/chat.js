const byId = id => document.getElementById(id)
const form = document.querySelector("form")
const input = byId("prompt")
let task = location.hash.slice(1)
let timer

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
  form.querySelector("label").textContent = "Ваш ответ"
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
  byId("error").textContent = state.error || ""
  if (state.status === "working") timer = setTimeout(refresh, 300)
}

async function refresh() {
  const id = task
  try {
    const response = await fetch("/studio/" + id)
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
  form.hidden = true
  refresh()
}
