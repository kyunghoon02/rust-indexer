const REFRESH_MS = 30_000;
const COLUMNS = 24;
const RANGES = [1800, 7200, 50400];
const ZERO = "0x" + "0".repeat(40);
/** Known chains, by id. Others get no links and no times. */
const CHAINS = { 1: { explorer: "https://etherscan.io", blockSeconds: 12 } };

const compact = new Intl.NumberFormat("ko-KR", { notation: "compact", maximumFractionDigits: 1 });
/** Also takes decimal strings, which keep digits that a number would lose. */
const exact = new Intl.NumberFormat("ko-KR", { maximumFractionDigits: 100 });
const span = ({ first, last }) => `${exact.format(first)} ~ ${exact.format(last)}`;

const byId = (id) => document.getElementById(id);
const params = new URLSearchParams(location.search);
const blocks = RANGES.find((range) => String(range) === params.get("blocks")) ?? 7200;

function element(tag, className, ...children) {
  const node = document.createElement(tag);
  if (className) node.className = className;
  node.append(...children);
  return node;
}

/** Fills a navigation with one link per value of a parameter. */
function choices(id, name, values, current, label) {
  byId(id).replaceChildren(...values.map((value) => {
    const link = element("a", "", label(value));
    link.href = `?${new URLSearchParams({ table, blocks, [name]: value })}`;
    if (value === current) link.setAttribute("aria-current", "page");
    return link;
  }));
}

/** Shortened bytes, with a link if they are an address or a transaction. */
function bytes(value, chain, kind) {
  const short = value.length > 20 ? `${value.slice(0, 8)}…${value.slice(-4)}` : value;
  const explorer = CHAINS[chain]?.explorer;
  const node = element(kind && explorer ? "a" : "span", "bytes", short);
  node.title = value;
  if (node.tagName === "A") {
    node.href = `${explorer}/${kind}/${value}`;
    node.target = "_blank";
    node.rel = "noreferrer";
  }
  return node;
}

const address = (value, chain) => bytes(value, chain, value.length === 42 && "address");

/** Fills a table. Cells that are not elements are numbers, aligned to the right. */
function fill(id, headers, rows) {
  const isNumber = headers.map((_, i) => rows.length > 0 && !(rows[0][i] instanceof Node));
  const cell = (tag, value, i) => element(tag, isNumber[i] ? "number" : "",
    tag === "td" && isNumber[i] ? exact.format(value) : value);
  byId(id).replaceChildren(
    element("thead", "", element("tr", "", ...headers.map((header, i) => cell("th", header, i)))),
    element("tbody", "", ...rows.map((row) => element("tr", "", ...row.map((value, i) => cell("td", value, i))))));
}

/** Round values from 0 to at least `max`. */
function ticks(max) {
  const power = 10 ** Math.floor(Math.log10(max || 1));
  const step = [0.2, 0.5, 1, 2, 5].map((n) => n * power).find((n) => max / n <= 5);
  return Array.from({ length: Math.ceil(max / step) + 1 }, (_, i) => i * step);
}

function chart(id, buckets, value) {
  const scale = ticks(Math.max(...buckets.map((bucket) => Number(value(bucket)))));
  const top = scale.at(-1) || 1;
  const tooltip = element("div", "tooltip");
  tooltip.hidden = true;

  const lines = scale.slice(1).map((n) => {
    const line = element("div", "tick", element("span", "", compact.format(n)));
    line.style.bottom = `${(n / top) * 100}%`;
    return line;
  });
  // With fewer buckets than columns, the last one still ends on the right.
  const offset = COLUMNS - buckets.length;
  const bars = buckets.map((bucket, i) => {
    const bar = element("div", "bar");
    bar.style.gridColumn = offset + i + 1;
    bar.style.setProperty("--height", `${(Number(value(bucket)) / top) * 100}%`);
    bar.onpointerenter = () => {
      tooltip.replaceChildren(
        element("div", "", `블록 ${span(bucket.blocks)}`),
        element("div", "", exact.format(value(bucket))),
      );
      const center = ((offset + i + 0.5) / COLUMNS) * 100;
      tooltip.style.left = `clamp(80px, ${center}%, calc(100% - 100px))`;
      tooltip.hidden = false;
    };
    bar.onpointerleave = () => { tooltip.hidden = true; };
    return bar;
  });

  const first = buckets[0].blocks.first;
  const last = buckets.at(-1).blocks.last;
  // Below a few bars there is only room for one label.
  const labels = offset > COLUMNS / 2 ? [span({ first, last })] : [first, last].map(exact.format);
  const axis = element("div", "axis", ...labels.map((label) => element("span", "", label)));
  if (labels.length > 1) axis.style.marginLeft = `${(offset / COLUMNS) * 100}%`;
  byId(id).replaceChildren(
    element("div", "plot", ...lines, element("div", "bars", ...bars), tooltip), axis);
}

function duration(seconds) {
  const hours = seconds / 3600;
  return hours < 1 ? `${Math.round(seconds / 60)}분` : `${Math.round(hours)}시간`;
}

function show({ chain, blocks: stored, count, buckets, columns, latest, token }) {
  for (const node of document.querySelectorAll(".token")) node.hidden = !token;
  byId("count").textContent = exact.format(count);
  byId("first").textContent = exact.format(stored.first);
  byId("last").textContent = exact.format(stored.last);
  const size = blocks / COLUMNS;
  const seconds = CHAINS[chain]?.blockSeconds;
  for (const node of document.querySelectorAll(".bucket-size")) {
    const time = seconds ? ` (약 ${duration(size * seconds)})` : "";
    node.textContent = `막대 하나에 ${exact.format(size)}블록${time}`;
  }
  chart("counts", buckets, (bucket) => bucket.count);

  // The last column of a token transfer is its amount.
  const units = (amount) => {
    const digits = amount.padStart(token.decimals + 1, "0");
    const point = digits.length - token.decimals;
    return `${digits.slice(0, point)}.${digits.slice(point)}`;
  };
  const value = (text, i) => {
    if (columns[i].type === "bytea") return address(text, chain);
    if (token && i === columns.length - 1) return units(text);
    return ["bigint", "numeric"].includes(columns[i].type) ? text : element("span", "text", text);
  };
  const events = (id, rows) => fill(id,
    ["block", "tx", ...columns.map((column) => column.name)],
    rows.map((event) => [event.block, bytes(event.tx, chain, "tx"), ...event.values.map(value)]));
  events("latest", latest);

  const amounts = token ? (bucket) => [units(bucket.amount)] : () => [];
  fill("buckets", ["블록", "이벤트 수", ...(token ? ["전송량"] : [])],
    buckets.map((bucket) => [element("span", "", span(bucket.blocks)), bucket.count, ...amounts(bucket)]));
  if (!token) return;

  byId("amount").textContent = compact.format(units(token.amount));
  chart("amounts", buckets, (bucket) => units(bucket.amount));
  events("largest", token.largest);
  // The zero address stands for new tokens, or for those taken out.
  const addresses = (id, rows, zero) => fill(id, ["주소", "전송 수", "전송량"], rows.map((row) => {
    const link = address(row.address, chain);
    const name = row.address === ZERO ? element("span", "", `${zero} `, link) : link;
    return [name, row.count, units(row.amount)];
  }));
  addresses("senders", token.senders, "발행");
  addresses("receivers", token.receivers, "소각");
}

function status(message, isError = false) {
  byId("status").textContent = message;
  byId("status").classList.toggle("error", isError);
}

async function get(path) {
  const response = await fetch(path);
  if (!response.ok) throw new Error(`${path}: ${await response.text()}`);
  return response.text();
}

let table = params.get("table");
let listed;
let shown;
let note = "";

async function refresh() {
  const tables = JSON.parse(await get("api/tables"));
  if (!tables.includes(table)) table = tables[0];
  if (String(tables) !== listed) {
    listed = String(tables);
    choices("tables", "table", tables, table, (name) => name);
    choices("ranges", "blocks", tables.length ? RANGES : [], blocks, (range) => `${exact.format(range)}블록`);
  }
  if (!tables.length) {
    shown = undefined;
    document.querySelector("main").hidden = true;
    return status("아직 저장된 이벤트가 없습니다. 인덱서가 시작되면 표시됩니다.");
  }
  const text = await get(`api/events?${new URLSearchParams({ table, blocks })}`);
  // Often still the same, since the server keeps results for a while.
  if (text === shown) return status(note);
  const events = JSON.parse(text);
  document.querySelector("main").hidden = !events.blocks;
  note = "아직 저장된 블록이 없습니다. 인덱서가 첫 구간을 저장하면 표시됩니다.";
  if (events.blocks) {
    show(events);
    const { first, last } = events.blocks;
    note = last - first + 1 < blocks ? "저장된 블록이 선택한 범위보다 적어 저장된 만큼만 표시합니다." : "";
  }
  status(note);
  shown = text;
}

async function run() {
  try {
    await refresh();
  } catch (error) {
    console.error(error);
    status("데이터를 불러오지 못했습니다. 30초 뒤에 다시 시도합니다.", true);
  }
  setTimeout(run, REFRESH_MS);
}

run();
