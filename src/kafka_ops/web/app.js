// The chat page. Everything from the server is added as text, never as HTML.

const $ = (id) => document.getElementById(id);
const EXAMPLES = ["What is wrong with the cluster?", "Why is a consumer group falling behind?", "Is any broker disk filling up?"];
const CAUSES = {
  consumer_down: "The consumer is not running",
  slow_consumer: "The consumer is too slow",
  too_few_partitions: "The topic has too few partitions",
  hot_partition: "One partition gets most of the messages",
  stuck_partition: "One partition is stuck",
  broker_down: "A broker is down",
  replication_throttled: "A replication throttle was left behind",
  no_retention_limit: "A topic without a limit is filling the disk",
  healthy: "No problem found",
  unknown: "The cause is not clear",
};
const STATES = {
  running: "Looking", waiting: "Needs your decision", diagnosed: "Diagnosed", fixing: "Fixing",
  fixed: "Fixed", rejected: "Rejected", failed: "Failed",
};
let open = null;

function el(tag, text, options = {}) {
  const node = Object.assign(document.createElement(tag), options);
  if (text !== undefined && text !== null) node.textContent = text;
  return node;
}

async function api(path, body) {
  const options = body && { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) };
  const response = await fetch(`/api/${path}`, options);
  const answer = await response.json().catch(() => ({}));
  if (!response.ok) throw new Error(typeof answer.detail === "string" ? answer.detail : `The server answered ${response.status}`);
  return answer;
}

function start() {
  open = null;
  const box = el("div", null, { className: "start" });
  const examples = el("div");
  for (const text of EXAMPLES) examples.append(el("button", text, { type: "button", onclick: () => ask(text) }));
  box.append(el("h2", "What is wrong with the cluster?"));
  box.append(el("p", "The agent reads metrics, settings and runbooks. It changes nothing until you approve a fix."), examples);
  $("chat").replaceChildren(box);
  history();
}

async function ask(text) {
  open = null;
  const button = $("ask").querySelector("button");
  if (button.disabled) return;
  button.disabled = true;
  const busy = el("p", "Checking metrics, settings and runbooks…", { className: "busy" });
  $("chat").replaceChildren(el("div", text, { className: "question" }), busy);
  try {
    const incident = await api("incidents", { question: text });
    if (busy.isConnected) show(incident);
  } catch (error) {
    busy.textContent = `${error.message}. Check that the agent is running, then ask again.`;
    busy.classList.add("failed");
  }
  button.disabled = false;
  refresh();
}

function show(incident) {
  open = incident.id;
  const card = el("article", null, { className: "answer" });
  const found = incident.diagnosis;
  card.append(el("h2", found ? CAUSES[found.cause] : "No diagnosis"));
  const about = [found?.target, incident.seconds !== null && `${incident.seconds} s`, incident.model];
  card.append(el("p", about.filter(Boolean).join(" · "), { className: "about" }));
  if (found) {
    card.append(el("p", found.summary));
    const list = el("ul");
    for (const line of found.evidence) list.append(el("li", line));
    card.append(el("h3", "Evidence"), list);
  }
  if (incident.citations.length) card.append(el("h3", "Runbook steps"), steps(incident.citations));
  if (incident.status === "waiting") card.append(decision(incident));
  else if (incident.plan) {
    const by = incident.decided_by && (incident.status === "rejected" ? `Rejected by ${incident.decided_by}` : `Approved by ${incident.decided_by}`);
    card.append(el("p", [incident.plan.title, by].filter(Boolean).join(". "), { className: "result" }));
  }
  if (incident.outcome) card.append(el("p", incident.outcome, { className: incident.status === "failed" ? "failed" : "" }));
  card.append(trail(incident.steps));
  $("chat").replaceChildren(el("div", incident.question, { className: "question" }), card);
}

function steps(citations) {
  const list = el("ul", null, { className: "steps" });
  for (const cited of citations) {
    const row = el("li");
    const link = el("button", cited.step, { type: "button", title: `Open ${cited.title}` });
    link.onclick = async () => {
      const old = row.querySelector(".page");
      if (old) return old.remove();
      const page = await api(`runbooks/${cited.step.split(".")[0]}`);
      const box = el("div", null, { className: "page" });
      const all = el("ol");
      page.steps.forEach((text, i) => all.append(el("li", text, { className: `${page.id}.${i + 1}` === cited.step ? "cited" : "" })));
      box.append(el("strong", page.title), el("p", page.about), all);
      row.append(box);
    };
    row.append(link, el("span", cited.text));
    list.append(row);
  }
  return list;
}

function decision(incident) {
  const box = el("section", null, { className: "fix" });
  const form = el("form");
  const name = el("input", null, { required: true, maxLength: 80, placeholder: "Your name", ariaLabel: "Your name" });
  const yes = el("button", "Approve", { className: "approve", value: "yes" });
  const no = el("button", "Reject", { value: "no" });
  form.append(name, yes, no);
  form.onsubmit = async (event) => {
    event.preventDefault();
    yes.disabled = no.disabled = true;
    try {
      const done = await api(`incidents/${incident.id}/decision`, { approve: event.submitter === yes, by: name.value });
      if (open === incident.id) show(done);
    } catch (error) {
      box.append(el("p", error.message, { className: "failed" }));
    }
    refresh();
  };
  box.append(el("strong", `Proposed fix: ${incident.plan.title}`), el("p", incident.plan.warning), form);
  return box;
}

function trail(calls) {
  const box = el("details");
  box.append(el("summary", `What the agent did (${calls.length} calls)`));
  for (const call of calls) {
    const values = Object.values(call.arguments);
    const about = call.tool === "submit_diagnosis" ? "" : values.join(", ");
    box.append(el("strong", about ? `${call.tool}: ${about}` : call.tool), el("pre", JSON.stringify(call.answer, null, 1)));
  }
  return box;
}

async function history() {
  try {
    const rows = await api("incidents");
    $("history").replaceChildren(...rows.map((row) => {
      const button = el("button", CAUSES[row.cause] ?? row.question, { type: "button" });
      button.append(el("span", [STATES[row.status], row.target].filter(Boolean).join(" · ")));
      button.append(el("span", new Date(row.created_at).toLocaleString([], { dateStyle: "medium", timeStyle: "short" })));
      if (row.id === open) button.setAttribute("aria-current", "true");
      button.onclick = async () => { show(await api(`incidents/${row.id}`)); history(); };
      const item = el("li");
      item.append(button);
      return item;
    }));
  } catch { /* The next refresh tries again */ }
}

async function cluster() {
  const item = (name, value, bad) => {
    const node = el("li", `${name} `, { className: bad ? "bad" : "" });
    node.append(el("b", value));
    return node;
  };
  try {
    const now = await api("cluster");
    const lag = now.lag.length ? now.lag[0].messages : 0;
    const disk = Math.max(0, ...Object.values(now.disk_used_percent));
    const out = Object.values(now.under_replicated_partitions).reduce((a, b) => a + b, 0);
    $("cluster").replaceChildren(
      item("Brokers", `${now.brokers_up.length} of ${now.brokers_expected.length}`, now.brokers_up.length < now.brokers_expected.length),
      item("Under-replicated", out, out > 0),
      item("Largest lag", lag.toLocaleString(), lag > 300),
      item("Fullest disk", `${Math.round(disk)}%`, disk >= 80),
      item("Model", now.model),
    );
  } catch {
    $("cluster").replaceChildren(item("Cluster", "not reachable", true));
  }
}

function refresh() { history(); cluster(); }

$("ask").onsubmit = (event) => {
  event.preventDefault();
  const text = $("question").value.trim();
  if (text) { $("question").value = ""; ask(text); }
};
$("new").onclick = () => { start(); $("question").focus(); };
start();
cluster();
setInterval(cluster, 10000);
