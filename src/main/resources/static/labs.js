"use strict";

const GLOSSARY = [
  ["Событие (запись)", "Сообщение о том, что что-то случилось. У него есть ключ и содержимое."],
  ["Топик", "Именованный журнал событий. Новые дописываются в конец, прочитанные не исчезают."],
  ["Раздел", "Топик разрезан на разделы. Внутри раздела порядок строгий, между разделами его нет."],
  ["Offset", "Номер записи внутри раздела. В каждом разделе свой счёт с нуля."],
  ["Продюсер", "Приложение, которое пишет в топик."],
  ["Консьюмер", "Приложение, которое читает топик."],
  ["Группа", "Консьюмеры с одинаковым group.id. Для Kafka это один сервис в нескольких экземплярах."],
  ["Закладка, commit", "Место в разделе, с которого группа продолжит чтение. Commit её передвигает. На схеме это вертикальная черта."],
  ["Брокер", "Сервер Kafka, который хранит записи."]
];
const SETTINGS = {
  commit: "commit", processingMs: "обработка, мс", slowKeys: "медленные ключи, мс", writesDb: "пишет в базу", unique: "база отклоняет повторы",
  attempts: "попыток (0: без предела)", backoffMs: "пауза между попытками, мс", giveUp: "потом", dlt: "топик для отложенных"
};
const SETTING_VALUES = { before: "до работы", after: "после работы", auto: "автоматически", stop: "остановиться", skip: "пропустить", dlt: "отложить", true: "да", false: "нет" };

const page = document.getElementById("page");
const toast = document.getElementById("toast");
const STATUS = {
  STOPPED: ["не запущен", ""], JOINING: ["входит в группу", "warn"], RUNNING: ["работает", "good"],
  PAUSED: ["на паузе", "warn"], CRASHED: ["убит", "bad"], FAILED: ["остановлен ошибкой", "bad"]
};
const OUTCOME = { OK: "обработано", DUPLICATE: "повтор отклонён", SKIPPED: "пропущено", DLT: "отложено", RETRY_TOPIC: "на повтор" };
let current = null;
let pollTimer = null;

const esc = (value) => String(value ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
const solvedLabs = () => JSON.parse(localStorage.getItem("solved-labs") || "[]");

async function api(path, options) {
  const response = await fetch(`/api/labs${path}`, options);
  const text = await response.text();
  const body = text ? JSON.parse(text) : null;
  if (!response.ok) throw new Error(body?.message || `Ошибка ${response.status}`);
  return body;
}

const post = (path, body) => api(path, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body || {}) });

function fail(error) {
  toast.textContent = error.message;
  toast.hidden = false;
  clearTimeout(fail.timer);
  fail.timer = setTimeout(() => { toast.hidden = true; }, 6000);
}

// --- navigation ---

async function route() {
  leaveLab();
  const [, tab = "labs", id] = location.hash.split("/");
  document.querySelectorAll("[data-tab]").forEach((link) => {
    if (link.dataset.tab === tab) link.setAttribute("aria-current", "page");
    else link.removeAttribute("aria-current");
  });
  page.innerHTML = `<p class="status"><span class="spin"></span>Загружаю</p>`;
  try {
    if (tab === "questions") await showQuestions(id);
    else if (tab === "blocks") await showBlocks();
    else if (id) await openLab(id);
    else await showLabs();
  } catch (error) {
    page.innerHTML = `<p>Не получилось загрузить: ${esc(error.message)}</p><p><button class="btn" id="again">Повторить</button></p>`;
    document.getElementById("again").addEventListener("click", route);
  }
}

function leaveLab() {
  clearTimeout(pollTimer);
  if (current) fetch(`/api/labs/sessions/${current.id}`, { method: "DELETE", keepalive: true }).catch(() => {});
  current = null;
}

// --- list ---

async function showLabs() {
  const labs = await api("");
  const done = solvedLabs();
  page.innerHTML = `
    <h1>Почини систему сам</h1>
    <p class="lead">В каждой задаче что-то сломано или вот-вот сломается. Доступны только те действия, что имеют отношение к делу. Всё происходит на настоящей Kafka, ничего не нарисовано заранее.</p>
    <ul class="cards">${labs.map((lab) => `
      <li><a class="card ${done.includes(lab.id) ? "done" : ""}" href="#/labs/${esc(lab.id)}">
        <h2>${lab.order}. ${esc(lab.title)}</h2>
        <p>${esc(lab.problem.split("\n")[0])}</p>
        <span class="foot">Вопросы ${lab.backlog.join(", ")}</span>
      </a></li>`).join("")}</ul>`;
}

// --- lab ---

async function openLab(id) {
  const labs = await api("");
  const lab = labs.find((item) => item.id === id);
  if (!lab) throw new Error("такой задачи нет");
  const state = await post(`/${id}/sessions`);
  current = { id: state.id, lab, labs, facts: [], seen: 0, state, known: new Set(), choices: {}, openWhy: new Set() };
  page.innerHTML = `
    <div class="lab-head">
      <h1>${lab.order}. ${esc(lab.title)}</h1>
      <button class="btn" id="restart">Начать заново</button>
    </div>
    <div class="lab">
      <div class="stack intro">
        <section class="panel"><h2>Что случилось</h2><p class="prose">${esc(lab.problem.trim())}</p></section>
        <section class="panel"><h2>Задача</h2><p>${esc(lab.task)}</p></section>
        <section class="panel"><h2>Цели</h2><ul class="goals" id="goals"></ul></section>
        <section class="panel" id="predict" ${lab.prediction ? "" : "hidden"}></section>
        <details class="panel"><summary>Что значат слова</summary><dl class="glossary">${GLOSSARY.map(([word, about]) => `<dt>${word}</dt><dd>${about}</dd>`).join("")}</dl></details>
        ${lab.limits ? `<p class="small muted">Чего здесь не видно: ${esc(lab.limits)}</p>` : ""}
      </div>
      <div class="stack view">
        <section class="panel solved" id="solved" tabindex="-1" hidden></section>
        <section class="panel scheme"><div class="status" id="status" role="status"></div><div class="world" id="world"></div></section>
        <section class="panel log"><h2>Журнал</h2><ol class="journal" id="journal"></ol></section>
      </div>
      <div class="stack do">
        <section class="panel"><h2>Что можно сделать</h2><p class="small muted">Ошибаться полезно: сломай, посмотри журнал и начни заново.</p><div class="actions" id="actions"></div></section>
        <section class="panel"><h2>Застрял?</h2>
          <div class="hints">
            <button class="btn" data-hint="ask">Задай наводящий вопрос</button>
            <button class="btn" data-hint="missing">Подскажи, чего не хватает</button>
            <button class="btn" data-hint="show">Покажи решение и код</button>
          </div>
          <div id="hint" aria-live="polite"></div>
        </section>
      </div>
    </div>`;
  document.getElementById("restart").addEventListener("click", route);
  page.querySelectorAll("[data-hint]").forEach((button) => button.addEventListener("click", () => hint(button.dataset.hint)));
  absorb(state);
  schedule();
}

function schedule() {
  const mine = current;
  pollTimer = setTimeout(async () => {
    if (current !== mine) return;
    try {
      const state = await api(`/sessions/${mine.id}?after=${mine.seen}`);
      if (current !== mine) return;
      absorb(state);
    } catch (error) {
      if (current !== mine) return;
      document.getElementById("status").textContent = `Нет связи с задачей: ${error.message}`;
    }
    schedule();
  }, mine.state.running ? 350 : 1200);
}

function absorb(state) {
  const fresh = state.facts.filter((fact) => fact.seq > current.seen);
  current.facts.push(...fresh);
  if (fresh.length) current.seen = fresh[fresh.length - 1].seq;
  current.state = state;
  renderStatus(state);
  renderGoals(state);
  renderPrediction(state);
  renderActions(state);
  renderWorld(state);
  const wasSolved = !document.getElementById("solved").hidden;
  if (fresh.length) renderJournal(fresh);
  renderSolved(state);
  if (state.solved && !wasSolved) { // the outcome takes room from the journal, so keep the last lines in view
    const journal = document.getElementById("journal");
    journal.scrollTop = journal.scrollHeight;
  }
}

function update(id, html) {
  const node = document.getElementById(id);
  if (node.dataset.html === html) return false;
  node.dataset.html = html;
  node.innerHTML = html;
  return true;
}

function renderStatus(state) {
  const action = state.actions.find((item) => item.id === state.running);
  const text = state.running === "setup" ? "Готовлю топики и сервисы" : `Выполняется: ${esc(action?.label)}`;
  update("status", state.running ? `<span class="spin"></span>${text}` : state.ready ? "Твой ход" : "Не удалось подготовить задачу. Проверь, что Kafka запущена, и начни заново.");
}

function renderGoals(state) {
  update("goals", state.goals.map((goal) => `<li class="${goal.met ? "met" : ""}"><span class="mark" aria-hidden="true">${goal.met ? "✓" : ""}</span><span>${esc(goal.text)}<span hidden>${goal.met ? ", достигнута" : ""}</span></span></li>`).join(""));
}

function renderPrediction(state) {
  const prediction = current.lab.prediction;
  if (!prediction) return;
  const label = (value) => prediction.options.find((option) => option.value === value)?.label;
  let html = `<h2>Сначала предположи</h2><p>${esc(prediction.question)}</p>`;
  if (!state.prediction) {
    html += `<div class="predict">${prediction.options.map((option) => `<button class="btn" data-predict="${esc(option.value)}">${esc(option.label)}</button>`).join("")}</div>`;
  } else if (state.prediction.why == null) {
    html += `<p class="muted">Твой ответ: ${esc(label(state.prediction.choice))}. Объяснение откроется, когда проверишь это на деле.</p>`;
  } else {
    html += `<div class="verdict ${state.prediction.correct ? "" : "miss"}"><b>${state.prediction.correct ? "Верно" : `Ты думал: ${esc(label(state.prediction.choice))}. На деле иначе`}</b><p>${esc(state.prediction.why)}</p></div>`;
  }
  if (update("predict", html)) {
    document.querySelectorAll("[data-predict]").forEach((button) => button.addEventListener("click", async () => {
      try {
        await post(`/sessions/${current.id}/prediction`, { choice: button.dataset.predict });
        await refresh();
      } catch (error) { fail(error); }
    }));
  }
}

async function refresh() {
  const mine = current;
  const state = await api(`/sessions/${mine.id}?after=${mine.seen}`);
  if (current === mine) absorb(state);
}

function renderActions(state) {
  const busy = Boolean(state.running) || !state.ready;
  const html = state.actions.map((action) => `
    <div class="action">
      ${action.ask.map((ask) => `<label>${esc(ask.label)}<select data-ask="${esc(action.id)}|${esc(ask.param)}" ${busy ? "disabled" : ""}>
        <option value="">выбери</option>
        ${ask.options.map((option) => `<option value="${esc(option.value)}" ${current.choices[`${action.id}|${ask.param}`] === option.value ? "selected" : ""}>${esc(option.label)}</option>`).join("")}
      </select></label>`).join("")}
      <div class="row">
        <button class="btn main" data-action="${esc(action.id)}" ${busy || action.left === 0 ? "disabled" : ""}>${esc(action.label)}${action.left === 0 ? " (уже сделано)" : ""}</button>
        <button class="why-btn" data-why="${esc(action.id)}" aria-expanded="${current.openWhy.has(action.id)}" aria-label="Что это значит: ${esc(action.label)}">?</button>
      </div>
      <p class="why" ${current.openWhy.has(action.id) ? "" : "hidden"}>${esc(action.why)}</p>
    </div>`).join("");
  if (!update("actions", html)) return;
  const root = document.getElementById("actions");
  root.querySelectorAll("[data-ask]").forEach((select) => select.addEventListener("change", () => {
    current.choices[select.dataset.ask] = select.value;
  }));
  root.querySelectorAll("[data-why]").forEach((button) => button.addEventListener("click", () => {
    const id = button.dataset.why;
    if (!current.openWhy.delete(id)) current.openWhy.add(id);
    renderActions(current.state);
    root.querySelector(`[data-why="${CSS.escape(id)}"]`).focus();
  }));
  root.querySelectorAll("[data-action]").forEach((button) => button.addEventListener("click", () => act(button.dataset.action)));
}

async function act(id) {
  const action = current.state.actions.find((item) => item.id === id);
  const choices = {};
  for (const ask of action.ask) {
    const value = current.choices[`${id}|${ask.param}`];
    if (!value) return fail(new Error(`Сначала выбери: ${ask.label}`));
    choices[ask.param] = value;
  }
  document.getElementById("hint").innerHTML = "";
  try {
    await post(`/sessions/${current.id}/actions/${id}`, choices);
    clearTimeout(pollTimer);
    await refresh();
    schedule();
  } catch (error) { fail(error); }
}

async function hint(level) {
  try {
    const help = await api(`/sessions/${current.id}/hints/${level}`);
    document.getElementById("hint").innerHTML = `<div class="hint-out"><p>${esc(help.text)}</p>
      ${help.unmet?.length ? `<p class="small">Ещё не достигнуто:</p><ul>${help.unmet.map((text) => `<li>${esc(text)}</li>`).join("")}</ul>` : ""}
      ${help.moves ? `<p class="small">Полное решение с чистого старта:</p><ol>${help.moves.map((text) => `<li>${esc(text)}</li>`).join("")}</ol>
        <p class="small">Как это выглядит в коде:</p><pre>${esc(help.code.trim())}</pre>` : ""}</div>`;
  } catch (error) { fail(error); }
}

// --- world ---

function groupColors(state) {
  const names = [...new Set(state.consumers.map((item) => item.group))];
  return (group) => `--gc: var(--g${names.indexOf(group) % 4})`;
}

function renderWorld(state) {
  const color = groupColors(state);
  const owners = {};
  state.consumers.forEach((item) => item.partitions.forEach((name) => { (owners[name] ||= []).push(item); }));
  const scroll = {};
  document.querySelectorAll("[data-tape]").forEach((tape) => {
    scroll[tape.dataset.tape] = tape.scrollLeft + tape.clientWidth >= tape.scrollWidth - 4 ? Infinity : tape.scrollLeft;
  });
  const arrived = [];
  const html = `
    <div class="line">${state.producers.map((item) => `<div class="box"><h3>${esc(item.title || item.id)}<span class="pill ${item.cut ? "bad" : ""}">${item.cut ? "нет связи" : "отправляет"}</span></h3>${settings(item.settings)}</div>`).join("")}</div>
    ${state.topics.map((topic) => renderTopic(topic, owners, color, arrived)).join("")}
    ${[...new Set(state.consumers.map((item) => item.group))].map((group) => `
      <div class="group" style="${color(group)}"><p class="name">Группа ${esc(group)}</p><div class="line">
        ${state.consumers.filter((item) => item.group === group).map(renderConsumer).join("")}</div></div>`).join("")}
    ${state.database ? renderDatabase(state.database) : ""}`;
  if (!update("world", html)) return;
  arrived.forEach((id) => current.known.add(id));
  document.querySelectorAll("[data-tape]").forEach((tape) => {
    const was = scroll[tape.dataset.tape];
    tape.scrollLeft = was === undefined || was === Infinity ? tape.scrollWidth : was;
  });
}

function settings(values) {
  const entries = Object.entries(values || {});
  return entries.length ? `<p class="settings">${entries.map(([name, value]) => `${esc(SETTINGS[name] || name)}: ${esc(settingValue(name, value))}`).join(" · ")}</p>` : "";
}

function settingValue(name, value) {
  if (value && typeof value === "object") return Object.entries(value).map(([key, item]) => `${key} ${item}`).join(", ");
  if (SETTINGS[name] && name !== "dlt" && SETTING_VALUES[value]) return SETTING_VALUES[value];
  return String(value).split(".").pop();
}

function renderTopic(topic, owners, color, arrived) {
  const copies = {};
  topic.partitions.forEach((partition) => partition.records.forEach((record) => { copies[record.id] = (copies[record.id] || 0) + 1; }));
  return `<section class="topic"><h2>Топик ${esc(topic.id)}</h2>${topic.partitions.map((partition) => {
    const marks = Object.entries(partition.committed);
    const at = (offset) => marks.filter(([, value]) => value === offset)
      .map(([group]) => `<span class="mark-off" style="${color(group)}" title="Закладка группы ${esc(group)}"></span>`).join("");
    const hidden = partition.count - partition.records.length;
    const cells = partition.records.map((record) => {
      const id = `${topic.id}/${partition.number}/${record.offset}`;
      arrived.push(id);
      return `${at(record.offset)}<div class="cell ${record.bad ? "bad" : ""} ${copies[record.id] > 1 ? "dup" : ""} ${current.known.has(id) ? "" : "new"}">
        <b>${esc(record.type)}</b>${esc(record.key ?? "без ключа")}<br><span class="muted">offset ${record.offset}${copies[record.id] > 1 ? " · копия" : ""}</span></div>`;
    }).join("");
    const reading = (owners[`${topic.id}/P${partition.number}`] || []).map((item) => `<span class="owner" style="${color(item.group)}">${esc(item.title || item.id)}</span>`).join(", ");
    return `<div class="partition"><div><b>Раздел ${partition.number}</b></div>
      <div class="tape" data-tape="${esc(topic.id)}/${partition.number}" tabindex="0" role="group" aria-label="Записи раздела ${partition.number}">
        ${hidden > 0 ? `<span class="empty">ещё ${hidden} раньше&nbsp;</span>` : ""}${cells || `<span class="empty">пусто</span>`}${at(partition.end)}</div>
      <div class="bookmarks">${reading ? `<div>читает ${reading}</div>` : `<div class="muted">никто не читает</div>`}
        ${marks.map(([group, offset]) => `<span style="${color(group)}">закладка ${esc(group)}: ${offset}, осталось ${Math.max(0, partition.end - offset)}</span>`).join("")}</div></div>`;
  }).join("")}</section>`;
}

function renderConsumer(item) {
  let [text, tone] = STATUS[item.status];
  if (item.status === "RUNNING" && item.partitions.length === 0) [text, tone] = ["простаивает", "warn"];
  const last = item.recent.slice(-3).map((record) => `${esc(record.type)} ${esc(record.key ?? "")}: ${OUTCOME[record.outcome] || ""}`);
  return `<div class="box ${item.status === "STOPPED" ? "off" : ""}"><h3>${esc(item.title || item.id)}<span class="pill ${tone}">${text}</span></h3>
    <p class="small">${item.partitions.length ? `Разделы: ${item.partitions.map((name) => esc(name.split("/P")[1])).join(", ")} · ` : ""}обработано ${item.processed}</p>
    ${last.length ? `<p class="small muted">${last.join("<br>")}</p>` : ""}${settings(item.settings)}</div>`;
}

function renderDatabase(db) {
  const count = {};
  db.rows.forEach((row) => { const id = `${row.service}|${row.eventId}`; count[id] = (count[id] || 0) + 1; });
  return `<section class="topic"><h2>База <span class="pill ${db.available ? "good" : "bad"}">${db.available ? "доступна" : "недоступна"}</span></h2>
    ${db.rows.length ? `<table><thead><tr><th>Чья строка</th><th>Ключ</th><th>Событие</th><th>Сумма</th></tr></thead><tbody>
      ${db.rows.map((row) => { const twice = count[`${row.service}|${row.eventId}`] > 1; return `<tr class="${twice ? "dup" : ""}"><td>${esc(row.service)}</td><td>${esc(row.key)}</td><td>${esc(row.type)}${twice ? " (повтор)" : ""}</td><td>${row.amount}</td></tr>`; }).join("")}
    </tbody></table>` : `<p class="empty">Строк нет</p>`}
    ${db.outbox.length ? `<p class="small">Outbox: ${db.outbox.map((row) => `${esc(row.type)} ${esc(row.key)}, ${row.sent ? "отправлено" : "ждёт отправки"}`).join("; ")}</p>` : ""}</section>`;
}

function renderJournal(fresh) {
  const list = document.getElementById("journal");
  const stick = list.scrollTop + list.clientHeight >= list.scrollHeight - 30;
  const titles = Object.fromEntries([...current.state.producers, ...current.state.consumers].map((item) => [item.id, item.title || item.id]));
  list.insertAdjacentHTML("beforeend", fresh.map((fact) => `<li class="${fact.type === "ACTION" ? "step" : ""}"><time>${(fact.atMs / 1000).toFixed(1)} с</time><span class="who">${esc(titles[fact.actor] || fact.actor)}</span><span class="text ${esc(fact.level)}">${esc(fact.text)}</span></li>`).join(""));
  if (stick) list.scrollTop = list.scrollHeight;
}

function renderSolved(state) {
  const box = document.getElementById("solved");
  if (!state.solved || !box.hidden) return;
  const done = solvedLabs();
  if (!done.includes(state.labId)) localStorage.setItem("solved-labs", JSON.stringify([...done, state.labId]));
  const next = current.labs[current.labs.findIndex((item) => item.id === state.labId) + 1];
  box.innerHTML = `<h2>Решено</h2><p class="prose">${esc(state.debrief.trim())}</p>
    <h3>Как ответить на собеседовании</h3><p>${esc(state.interview)}</p>
    <details><summary>Как это выглядит в коде</summary><pre>${esc(state.code.trim())}</pre></details>
    ${next ? `<p><a href="#/labs/${esc(next.id)}">Следующая задача: ${esc(next.title)}</a></p>` : ""}`;
  box.hidden = false;
  box.focus({ preventScroll: true });
  box.scrollIntoView({ block: "nearest" });
}

// --- questions and blocks ---

function readiness(question) {
  if (question.lab) return ["можно пройти", "good"];
  return question.needs.length ? ["нужен новый кубик", "warn"] : ["можно собрать", ""];
}

async function showQuestions(open) {
  const { questions, blocks } = await api("/questions");
  const groups = [...new Set(questions.map((item) => item.group))];
  const total = (name) => questions.filter((item) => readiness(item)[0] === name).length;
  page.innerHTML = `<h1>100 вопросов</h1>
    <p class="lead">Замысел сценария на каждый вопрос. Уже можно пройти: ${total("можно пройти")}. Можно собрать из готовых кубиков: ${total("можно собрать")}. Сначала нужен новый кубик: ${total("нужен новый кубик")}.</p>
    <div class="filters"><label>Тема<select id="f-group"><option value="">все</option>${groups.map((name) => `<option>${esc(name)}</option>`).join("")}</select></label>
      <label>Готовность<select id="f-ready"><option value="">любая</option><option>можно пройти</option><option>можно собрать</option><option>нужен новый кубик</option></select></label>
      <label>Поиск<input id="f-text" type="search"></label></div><div id="q-list"></div>`;
  const draw = () => {
    const group = document.getElementById("f-group").value;
    const ready = document.getElementById("f-ready").value;
    const text = document.getElementById("f-text").value.toLowerCase();
    const shown = questions.filter((item) => (!group || item.group === group) && (!ready || readiness(item)[0] === ready)
      && (!text || JSON.stringify(item).toLowerCase().includes(text)));
    document.getElementById("q-list").innerHTML = shown.map((item) => {
      const [label, tone] = readiness(item);
      return `<details class="q" id="q-${item.n}" ${String(item.n) === open ? "open" : ""}><summary><span class="n">${item.n}</span><span class="t">${esc(item.title)}</span><span class="pill ${tone}">${label}</span></summary>
        <div class="q-body">${item.lab ? `<p><a href="#/labs/${esc(item.lab)}">Открыть задачу</a></p>` : ""}<dl>
          ${row("Что случилось", item.story)}${row("О чём подумать", item.think)}
          <div><dt>Что разрешено</dt><dd><ul>${item.allow.map((action) => `<li>${esc(action.label)} <code>${esc(action.block)}</code>${blocks.includes(action.block) ? "" : " <span class=\"pill warn\">кубика ещё нет</span>"}</li>`).join("")}</ul></dd></div>
          ${row("Соблазн", item.trap)}${row("Когда решено", item.goal)}${row("Наводящий вопрос", item.ask)}${row("Чего не хватает", item.missing)}${row("Решение", item.show)}${row("Что нового узнаёшь", item.aha)}
          ${item.needs.length ? `<div><dt>Что добавить в конструктор</dt><dd><ul>${item.needs.map((need) => `<li>${esc(need)}</li>`).join("")}</ul></dd></div>` : ""}</dl></div></details>`;
    }).join("") || "<p>Ничего не нашлось.</p>";
  };
  ["f-group", "f-ready", "f-text"].forEach((id) => document.getElementById(id).addEventListener("input", draw));
  draw();
  if (open) document.getElementById(`q-${open}`)?.scrollIntoView();
}

const row = (name, text) => text ? `<div><dt>${name}</dt><dd>${esc(text)}</dd></div>` : "";

async function showBlocks() {
  const { blocks, metrics } = await api("/blocks");
  const families = [...new Set(blocks.map((item) => item.family))];
  page.innerHTML = `<h1>Кубики</h1><p class="lead">Из них собраны все задачи. Каждый кубик делает настоящее действие с Kafka. Если для новой задачи чего-то не хватает, добавляется кубик, и он сразу доступен всем.</p>
    ${families.map((family) => `<h2 style="margin:18px 0 8px">${esc(family)}</h2><div class="block-list">${blocks.filter((item) => item.family === family).map((item) => `
      <section class="panel"><h3>${esc(item.title)} <code>${esc(item.name)}</code></h3><p class="small">${esc(item.about)}</p>
        <p class="small muted">${item.params.map((param) => `<code>${esc(param.name)}</code>${param.required ? "" : " (можно без него)"} ${esc(param.about)}`).join("; ")}</p>
        <p class="small muted">${item.usedBy.length ? `Используют: ${item.usedBy.map(esc).join(", ")}` : "Пока никто не использует"}</p></section>`).join("")}</div>`).join("")}
    <h2 style="margin:18px 0 8px">Чем проверяются цели</h2><div class="panel"><table>${Object.entries(metrics).map(([name, about]) => `<tr><td><code>${esc(name)}</code></td><td>${esc(about)}</td></tr>`).join("")}</table></div>`;
}

window.addEventListener("hashchange", route);
window.addEventListener("pagehide", leaveLab);
route();
