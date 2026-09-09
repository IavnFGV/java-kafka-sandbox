const scenarioId = new URLSearchParams(window.location.search).get("scenarioId") || "system-ready";
const runId = new URLSearchParams(window.location.search).get("runId");
const stream = document.getElementById("technical-log-stream");
const connectionState = document.getElementById("connection-state");
const levelFilter = document.getElementById("level-filter");
const autoScroll = document.getElementById("auto-scroll");
const events = [];
let afterOffset = -1;
let replayGeneration = 0;
const timestampFormatter = new Intl.DateTimeFormat(undefined, {
  year: "numeric",
  month: "2-digit",
  day: "2-digit",
  hour: "2-digit",
  minute: "2-digit",
  second: "2-digit",
  fractionalSecondDigits: 3,
  hour12: false
});

document.getElementById("log-subtitle").textContent =
  `Scenario: ${scenarioId}${runId ? ` · run: ${runId}` : ""}. Kafka is the source of truth; offset is the replay cursor.`;
document.getElementById("clear-view").addEventListener("click", () => {
  replayGeneration += 1;
  events.length = 0;
  afterOffset = -1;
  connectionState.textContent = "Replaying from the beginning…";
  render();
});
levelFilter.addEventListener("change", () => render());

function poll() {
  const generation = replayGeneration;
  const query = new URLSearchParams({ after: afterOffset, scenarioId });
  if (runId) query.set("runId", runId);
  fetch(`/api/technical-logs?${query}`)
    .then((response) => {
      if (!response.ok) throw new Error(`HTTP ${response.status}`);
      return response.json();
    })
    .then((batch) => {
      if (generation !== replayGeneration) {
        window.setTimeout(poll, 0);
        return;
      }
      afterOffset = batch.nextOffset;
      const hasNewEvents = batch.events.length > 0;
      if (hasNewEvents) events.push(...batch.events);
      connectionState.textContent = `Kafka connected · offset ${afterOffset}`;
      if (hasNewEvents) render(true);
      window.setTimeout(poll, 350);
    })
    .catch(() => {
      if (generation !== replayGeneration) {
        window.setTimeout(poll, 0);
        return;
      }
      connectionState.textContent = "Kafka unavailable · retrying";
      window.setTimeout(poll, 1500);
    });
}

function render(scrollForNewEvents = false) {
  const selectedLevel = levelFilter.value;
  const visible = events.filter((event) => selectedLevel === "ALL" || event.level === selectedLevel);
  if (visible.length === 0) {
    stream.innerHTML = '<p class="technical-log-empty">Waiting for matching Kafka events…</p>';
    return;
  }
  stream.innerHTML = visible.map((event) => `
    <article class="technical-log-row ${escapeHtml(event.level.toLowerCase())}${event.explanation ? " important" : ""}${event.source === "MANAGED_CONTEXT_SUCCESS" ? " success" : ""}${event.source === "MANAGED_CONTEXT_FAILURE" ? " failure" : ""}">
      <time>${escapeHtml(formatTimestamp(event.timestamp))}</time>
      <span class="technical-log-level">${escapeHtml(event.level)}</span>
      <span class="technical-log-source">${escapeHtml(event.source)} · ${escapeHtml(event.clientId)}</span>
      <span class="technical-log-message">${escapeHtml(event.message)}</span>
      ${event.explanation ? `<strong class="technical-log-explanation">What it means: ${escapeHtml(event.explanation)}</strong>` : ""}
    </article>`).join("");
  if (scrollForNewEvents && autoScroll.checked) stream.scrollTop = stream.scrollHeight;
}

function escapeHtml(value) {
  return String(value ?? "")
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;")
    .replaceAll("'", "&#039;");
}

function formatTimestamp(value) {
  const normalized = typeof value === "number" && value < 1_000_000_000_000 ? value * 1000 : value;
  return timestampFormatter.format(new Date(normalized));
}

poll();
