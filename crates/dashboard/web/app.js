const REFRESH_MS = 30_000;
const COLUMNS = 24;
const RANGES = [1800, 7200, 50400];
/** With more tables than this, they can be searched. */
const MANY_TABLES = 10;
const ZERO = "0x" + "0".repeat(40);
/** Words that are written in capitals. */
const CAPITALS = new Set(["btc", "dai", "dao", "erc20", "eth", "lp", "nft", "usdc", "usdt", "wbtc", "weth"]);
/** Known chains, by id. Others get no links and no times. */
const CHAINS = { 1: { explorer: "https://etherscan.io", blockSeconds: 12 } };

const compact = new Intl.NumberFormat("ko-KR", { notation: "compact", maximumFractionDigits: 1 });
/** These also take decimal strings, which keep digits that a number would lose. */
const exact = new Intl.NumberFormat("ko-KR", { maximumFractionDigits: 100 });
const rounded = new Intl.NumberFormat("ko-KR", { maximumFractionDigits: 2 });
const rough = new Intl.NumberFormat("ko-KR", { maximumSignificantDigits: 3 });
const fine = new Intl.NumberFormat("ko-KR", { maximumSignificantDigits: 6 });
const scientific = new Intl.NumberFormat("en", { notation: "scientific", maximumFractionDigits: 3 });
const span = ({ first, last }) => `${exact.format(first)} ~ ${exact.format(last)}`;
/** Counts numbers within names, so that `a_2` comes before `a_10`. */
const byName = new Intl.Collator("en", { numeric: true }).compare;

const byId = (id) => document.getElementById(id);
const main = document.querySelector("main");
const params = new URLSearchParams(location.search);
const blocks = RANGES.find((range) => String(range) === params.get("blocks")) ?? 7200;

function element(tag, className, ...children) {
  const node = document.createElement(tag);
  if (className) node.className = className;
  node.append(...children);
  return node;
}

/** The name of a table in words, for example `usdc_transfers` as "USDC Transfers". */
function readable(name) {
  const words = name.split("_").filter(Boolean).map((word) =>
    CAPITALS.has(word) ? word.toUpperCase() : word[0].toUpperCase() + word.slice(1));
  return words.join(" ") || name;
}

/** Fills a navigation with one link per value of a parameter. */
function choices(id, name, values, current, label) {
  byId(id).replaceChildren(...values.map((value) => {
    const link = element("a", "", ...label(value));
    link.href = `?${new URLSearchParams({ table, blocks, [name]: value })}`;
    link.dataset.control = value;
    if (value === current) link.setAttribute("aria-current", "page");
    return link;
  }));
}

/** Bytes, with a link if they are an address or a transaction. */
function bytes(value, chain, kind, isShort = true) {
  const text = isShort && value.length > 20 ? `${value.slice(0, 8)}…${value.slice(-4)}` : value;
  const explorer = CHAINS[chain]?.explorer;
  const node = element(kind && explorer ? "a" : "span", "bytes", text);
  node.title = value;
  if (node.tagName === "A") {
    node.href = `${explorer}/${kind}/${value}`;
    node.target = "_blank";
    node.rel = "noreferrer";
  }
  return node;
}

/** `10^-decimals` units as a decimal string. */
function units(amount, decimals) {
  const digits = amount.padStart(decimals + 1, "0");
  const point = digits.length - decimals;
  return `${digits.slice(0, point)}.${digits.slice(point)}`;
}

/** A number as a power of ten, for those that would be too long otherwise. */
function power(number) {
  const [mantissa, exponent] = scientific.format(number).split("E");
  return element("span", "", `${mantissa}×10`, element("sup", "", exponent));
}

/** A number with most of its digits that still fits into a column. */
function short(number) {
  const size = Math.abs(number);
  if (size >= 1e15 || (size > 0 && size < 1e-6)) return power(number);
  return (size < 1 ? fine : rounded).format(number);
}

/** A number with only a few digits. */
function brief(number) {
  const size = Math.abs(number);
  if (size >= 1e-6 && size < 0.1) return rough.format(number);
  const text = compact.format(number);
  const isLost = /^-?0$/.test(text) && Number(number) !== 0;
  return isLost || size >= 1e16 ? power(number) : text;
}

/** A number with only a few digits, and with more below it unless there are none. */
function sizes(number) {
  const [large, small] = [element("strong", "", brief(number)), element("small", "", short(number))];
  if (small.textContent === large.textContent) small.replaceChildren();
  return [large, small];
}

/** Names and values, in full. */
function describe(values) {
  return element("dl", "detail", ...values.flatMap(([name, value]) => {
    if (value instanceof Element) value.dataset.control = `detail ${name}`;
    return [element("dt", "", name), element("dd", "", value)];
  }));
}

/** A button that shows and hides the details of the row with this id. */
function toggle(id, name, details) {
  const button = element("button", "toggle");
  button.type = "button";
  button.ariaLabel = `${name}의 모든 값`;
  button.dataset.control = "toggle";
  details.id = `${id}-details`;
  button.setAttribute("aria-controls", details.id);
  const show = () => {
    details.hidden = !opened.has(id);
    button.ariaExpanded = String(!details.hidden);
  };
  button.onclick = () => {
    if (!opened.delete(id)) opened.add(id);
    show();
  };
  show();
  return button;
}

/**
 * Fills a table. Each column has a `label` and a `cell` that returns the content
 * for a row. `key` identifies a row across refreshes, and `details` returns what
 * it shows when it is opened, with a `name` for the button.
 */
function fill(id, columns, rows, { key, name, details } = {}) {
  const className = ({ isNumber, grows }) => (isNumber ? "number" : grows ? "grow" : "");
  const head = columns.map((column) =>
    element("th", className(column), column.isRaw ? element("span", "column", column.label) : column.label));
  const body = rows.flatMap((row) => {
    const tr = element("tr", "", ...columns.map((column) => {
      const cell = element("td", className(column), column.cell(row));
      const link = cell.querySelector("a");
      if (link) link.dataset.control = column.label;
      return cell;
    }));
    if (key) tr.id = `${id}-${key(row)}`;
    if (!details) return [tr];
    const cell = element("td", "", details(row));
    cell.colSpan = columns.length + 1;
    const detail = element("tr", "details", cell);
    tr.prepend(element("td", "opener", toggle(tr.id, name(row), detail)));
    return [tr, detail];
  });
  if (details) {
    const opener = element("th", "opener");
    opener.ariaLabel = "자세히";
    head.unshift(opener);
  }
  byId(id).replaceChildren(element("thead", "", element("tr", "", ...head)), element("tbody", "", ...body));
}

/** Replaces rows, but keeps the focus on what is still there. */
function keepFocus(render) {
  const { id } = document.activeElement?.closest("[id]") ?? {};
  const { control } = document.activeElement?.dataset ?? {};
  render();
  if (!control) return;
  const controls = [...(byId(id)?.querySelectorAll("[data-control]") ?? [])];
  // The link of a row moves above the table once all rows have the same value.
  const same = [...controls, ...document.querySelectorAll(".same [data-control]")];
  (same.find((other) => other.dataset.control === control) ?? controls[0])?.focus({ preventScroll: true });
}

/** Round values from 0 to at least `max`. */
function ticks(max, isWhole) {
  const power = 10 ** Math.floor(Math.log10(max || 1));
  const steps = [0.2, 0.5, 1, 2, 5].map((n) => n * power);
  const step = steps.find((n) => max / n <= 4 && (!isWhole || n >= 1));
  return Array.from({ length: Math.max(1, Math.ceil(max / step)) + 1 }, (_, i) => i * step);
}

/** A smooth path through points that never goes above or below its neighbours. */
function curve(points) {
  const slopes = points.slice(1).map(([x, y], i) => (y - points[i][1]) / (x - points[i][0]));
  const tangents = points.map((_, i) => {
    const [before, after] = [slopes[i - 1], slopes[i]];
    if (before === undefined || after === undefined) return before ?? after ?? 0;
    return before * after <= 0 ? 0 : (2 * before * after) / (before + after);
  });
  return points.map(([x, y], i) => {
    if (i === 0) return `M${x},${y}`;
    const [fromX, fromY] = points[i - 1];
    const third = (x - fromX) / 3;
    return `C${fromX + third},${fromY + tangents[i - 1] * third} ${x - third},${y - tangents[i] * third} ${x},${y}`;
  }).join("");
}

const percent = (value) => `${value}%`;

function placed(className, styles, ...children) {
  const node = element("div", className, ...children);
  Object.assign(node.style, styles);
  return node;
}

/** Index of the selected bucket by chart, also after a refresh. */
const selected = new Map();

/**
 * Draws `value` of the buckets. The figure above shows the total, and the value
 * of a bucket while that is selected with the pointer or the keyboard.
 */
function chart(id, figure, { name, label = name, part = `선택한 구간의 ${name}`, total, buckets, value, write, isWhole, isCurve }) {
  const values = buckets.map((bucket) => Number(value(bucket)));
  const scale = ticks(Math.max(...values), isWhole);
  const top = scale.at(-1);
  // With fewer buckets than columns, the last one still ends on the right.
  const offset = COLUMNS - buckets.length;
  const width = 100 / COLUMNS;
  const left = (i) => (offset + i + 0.5) * width;
  const height = (i) => (values[i] / top) * 100;

  const plot = element("div", "plot");
  const marks = [];
  if (isCurve) {
    const line = curve(values.map((_, i) => [left(i), 100 - height(i)]));
    const svg = `<svg viewBox="0 0 100 100" preserveAspectRatio="none" aria-hidden="true">
      <defs><linearGradient id="fade" x1="0" y1="0" x2="0" y2="1">
        <stop offset="0" stop-color="currentColor" stop-opacity="0.45"/><stop offset="1" stop-color="currentColor" stop-opacity="0.04"/>
      </linearGradient></defs>
      <path class="area" d="${line}L${left(values.length - 1)},100L${left(0)},100Z"/><path class="curve" d="${line}"/></svg>`;
    plot.innerHTML = svg;
    const highest = values.indexOf(Math.max(...values));
    marks.push(
      ...scale.slice(1).map((n) => placed("tick", { bottom: percent((n / top) * 100) }, element("span", "", brief(n)))),
      placed("peak", { left: percent(Math.max(6, left(highest))), top: percent(100 - height(highest)) }, brief(value(buckets[highest]))),
      placed("dot", { left: percent(left(highest)), top: percent(100 - height(highest)) }),
      placed("dot now", { left: percent(left(values.length - 1)), top: percent(100 - height(values.length - 1)) }),
      placed("edge", { left: percent(offset * width) }, exact.format(buckets[0].blocks.first)),
    );
    if (offset < COLUMNS - 6) marks.push(placed("edge now", { right: 0 }, exact.format(buckets.at(-1).blocks.last)));
  } else {
    marks.push(...values.map((value, i) => {
      const pill = placed("pill", { left: percent(left(i) - 1.5), height: percent(height(i)) });
      pill.hidden = value === 0;
      pill.classList.toggle("now", i === values.length - 1);
      return pill;
    }));
  }
  if (offset > 0) {
    const text = offset > 6 ? "저장하지 않은 블록" : "";
    marks.unshift(placed("missing", { width: percent(offset * width) }, text));
  }
  const mark = element("span");
  const guide = placed("guide", {}, mark);
  guide.hidden = true;
  plot.append(...marks, guide);

  const select = (index) => {
    // The old plot can still be left after it was replaced.
    if (!plot.isConnected) return;
    selected.set(id, index);
    const bucket = buckets[index];
    const number = bucket ? value(bucket) : total;
    byId(figure).replaceChildren(element("p", "", bucket ? part : label), ...write(number));
    guide.hidden = !bucket;
    // The range of the bucket needs the place of the highest value.
    plot.classList.toggle("selecting", Boolean(bucket));
    guide.style.left = percent(left(index ?? 0));
    mark.textContent = bucket ? span(bucket.blocks) : "";
    // Within the plot, also at its ends.
    mark.style.translate = percent(-left(index ?? 0));
    plot.querySelectorAll(".pill").forEach((pill, i) => pill.classList.toggle("selected", i === index));
    // The first position stands for all buckets together.
    plot.ariaValueNow = String(bucket ? index + 1 : 0);
    plot.ariaValueText = `${bucket ? `블록 ${span(bucket.blocks)}` : "전체"}: ${exact.format(number)}`;
  };
  plot.onpointermove = ({ clientX }) => {
    const box = plot.getBoundingClientRect();
    const index = Math.floor(((clientX - box.left) / box.width) * COLUMNS) - offset;
    select(index >= 0 && index < buckets.length ? index : undefined);
  };
  plot.onpointerleave = () => select(undefined);
  plot.onblur = () => select(undefined);
  plot.onkeydown = (event) => {
    const now = Number(plot.ariaValueNow);
    const next = { ArrowLeft: now - 1, ArrowRight: now + 1, Home: 0, End: buckets.length }[event.key];
    if (next === undefined) return;
    event.preventDefault();
    if (next >= 0 && next <= buckets.length) select(next ? next - 1 : undefined);
  };
  plot.tabIndex = 0;
  plot.role = "slider";
  plot.ariaLabel = `${name} 구간 선택`;
  plot.ariaValueMin = "0";
  plot.ariaValueMax = String(buckets.length);
  plot.dataset.control = "plot";
  // Removing the old plot can count as leaving it.
  const kept = selected.get(id);
  byId(id).replaceChildren(plot);
  select(buckets[kept] && kept);
}

function duration(seconds) {
  const hours = seconds / 3600;
  if (hours >= 48) return `${Math.round(hours / 24)}일`;
  return hours < 1 ? `${Math.round(seconds / 60)}분` : `${Math.round(hours)}시간`;
}

const key = (row) => `${row.tx}-${row.log_index}`;
const eventName = (row) => `블록 ${row.block}, 로그 ${row.log_index}`;

/** By list, what shows its latest rows once nobody reads the ones before any more. */
const waiting = new Map();

/** Shows the latest rows, unless someone reads the ones before. Then a button offers them. */
function showLatest(id, rows, render) {
  const [list, more] = [byId(id), byId(`${id}-more`)];
  const keys = rows.map(key).join();
  const update = () => {
    waiting.delete(id);
    more.hidden = true;
    list.dataset.rows = keys;
    render();
  };
  // While another tab is open, such as one of the links, nothing is :focus-visible.
  const isLeft = document.hidden && list.contains(document.activeElement);
  const isRead = isLeft || list.querySelector('[aria-expanded="true"], :focus-visible');
  if (!isRead || list.dataset.rows === keys) return update();
  waiting.set(id, () => showLatest(id, rows, render));
  more.hidden = false;
  more.onclick = () => {
    for (const row of opened) if (row.startsWith(`${id}-`)) opened.delete(row);
    update();
    list.querySelector("button, a").focus();
  };
}

/** How to show the values of an event. The last one of a transfer is its amount. */
function formatter({ chain, columns, token }) {
  const isNumber = (i) => ["bigint", "numeric"].includes(columns[i].type);
  const format = (text, i, isShort) => {
    if (columns[i].type === "bytea") return bytes(text, chain, text.length === 42 && "address", isShort);
    const number = token && i === columns.length - 1 ? units(text, token.decimals) : text;
    if (isNumber(i)) return isShort ? short(number) : exact.format(number);
    return isShort ? element("span", "text", text) : text;
  };
  /** All values of an event in full. */
  const details = (row) => {
    const values = columns.map(({ name }, i) => [name, format(row.values[i], i, false)]);
    return describe([["block", exact.format(row.block)], ["tx", bytes(row.tx, chain, "tx", false)], ...values]);
  };
  return { isNumber, format, details };
}

/** Shows events of any kind as rows of a table. */
function showEvents(id, rows, events) {
  const { chain, columns } = events;
  const { isNumber, format, details } = formatter(events);
  // A column with the same value in every row only takes away space.
  const isSame = (i) => rows.length > 1 && rows.every((row) => row.values[i] === rows[0].values[i]);
  const indexes = columns.map((_, i) => i);
  const same = indexes.filter(isSame).map((i) => {
    const value = format(rows[0].values[i], i, true);
    if (value instanceof Element) value.dataset.control = columns[i].name;
    return element("span", "", element("span", "column", columns[i].name), " ", value);
  });
  document.querySelector(".same").replaceChildren(...(same.length ? ["모든 행에 같은 값", ...same] : []));
  fill(id, [
    { label: "블록", isNumber: true, cell: (row) => exact.format(row.block) },
    ...indexes.filter((i) => !isSame(i)).map((i) => ({
      label: columns[i].name,
      isRaw: true,
      isNumber: isNumber(i),
      cell: (row) => format(row.values[i], i, true),
    })),
    { label: "트랜잭션", grows: true, cell: (row) => bytes(row.tx, chain, "tx") },
  ], rows, { key, name: eventName, details });
}

/** An address, or what the zero address stands for: new tokens, or those taken out. */
function party(value, chain, zero, control) {
  const node = value === ZERO ? element("span", "", zero) : bytes(value, chain, "address");
  node.title = value;
  node.dataset.control = control;
  return node;
}

/** A transfer as a line of a list. */
function transfer(id, row, events, hasBlock) {
  const { chain, token } = events;
  const [, from, to, amount] = row.values;
  const tx = bytes(row.tx, chain, "tx");
  tx.dataset.control = "tx";
  const detail = formatter(events).details(row);
  const item = element("li", "",
    element("div", "",
      element("div", "route",
        party(from, chain, "발행", "from"),
        element("span", "", element("i", "", "→"), party(to, chain, "소각", "to"))),
      element("div", "muted", hasBlock ? `블록 ${exact.format(row.block)} · ` : "", tx)),
    element("div", "amount", ...sizes(units(amount, token.decimals))));
  item.id = `${id}-${key(row)}`;
  item.append(toggle(item.id, eventName(row), detail), detail);
  return item;
}

function showTransfers(events) {
  const lines = (id, rows, hasBlock) => element("ol", "", ...rows.map((row) => transfer(id, row, events, hasBlock)));
  byId("largest").replaceChildren(lines("largest", events.token.largest, true));
  const byBlock = [...Map.groupBy(events.latest, (row) => row.block)];
  showLatest("recent", events.latest, () => byId("recent").replaceChildren(...byBlock.flatMap(([block, rows]) =>
    [element("h3", "", element("small", "", "블록"), exact.format(block)), lines("recent", rows, false)])));
}

function showAddresses(id, rows, zero, { chain, token }) {
  const most = Number(rows[0]?.amount);
  fill(id, [
    { label: "주소", cell: ({ address }) => party(address, chain, zero, "address") },
    {
      label: "",
      grows: true,
      cell: ({ amount }) => {
        const bar = element("span");
        bar.hidden = Number(amount) === 0;
        bar.style.width = percent((Number(amount) / most) * 100);
        return element("span", "share", bar);
      },
    },
    { label: "전송량", isNumber: true, cell: ({ amount }) => brief(units(amount, token.decimals)) },
    { label: "횟수", isNumber: true, cell: ({ count }) => brief(count) },
  ], rows, {
    key: ({ address }) => address,
    name: ({ address }) => address,
    details: ({ address, amount, count }) => describe([
      ["주소", bytes(address, chain, "address", false)],
      ["전송량", exact.format(units(amount, token.decimals))],
      ["횟수", exact.format(count)],
    ]),
  });
}

function show(events) {
  const { blocks: stored, count, buckets, latest, token } = events;
  for (const node of document.querySelectorAll(".token")) node.hidden = !token;
  byId("other").hidden = Boolean(token);
  byId("count").textContent = exact.format(count);
  byId("density").textContent = rough.format(count / (stored.last - stored.first + 1));
  byId("last").textContent = exact.format(stored.last);
  const counts = {
    name: "이벤트", total: count, buckets, value: (bucket) => bucket.count, isWhole: true,
    write: (number) => [element("strong", "", exact.format(number))],
  };
  if (count === 0) {
    for (const node of document.querySelectorAll(".events")) node.hidden = true;
    for (const node of document.querySelectorAll(".chart")) node.replaceChildren();
    byId("main-figure").replaceChildren(element("p", "", counts.name), element("strong", "", "0"));
    return;
  }
  for (const node of document.querySelectorAll(".chart, details")) node.hidden = false;

  const amount = (bucket) => units(bucket.amount, token.decimals);
  fill("buckets", [
    { label: "블록", cell: (bucket) => span(bucket.blocks) },
    { label: "이벤트", isNumber: true, cell: (bucket) => exact.format(bucket.count) },
    ...(token ? [{ label: "전송량", isNumber: true, cell: (bucket) => exact.format(amount(bucket)) }] : []),
  ], buckets);
  if (!token) {
    chart("main-chart", "main-figure", { ...counts, isCurve: true });
    showLatest("latest", latest, () => showEvents("latest", latest, events));
    return;
  }
  const total = units(token.amount, token.decimals);
  const write = (number) => {
    const [large, small] = sizes(number);
    if (token.symbol) large.append(element("span", "unit", token.symbol));
    return [large, small];
  };
  chart("main-chart", "main-figure", { name: "전송량", total, buckets, value: amount, write, isCurve: true });
  chart("count-chart", "count-figure", { ...counts, name: "이벤트 수", label: "전체", part: "선택한 구간" });
  showTransfers(events);
  showAddresses("senders", token.senders, "발행", events);
  showAddresses("receivers", token.receivers, "소각", events);
}

/** How long ago something was. Seconds would only change all the time. */
function ago(seconds) {
  return seconds < 60 ? "방금" : `${duration(seconds)} 전`;
}

/** When the indexer last stored a block. The time goes on if it stops, or if the page cannot ask any more. */
function showSaved() {
  byId("saved").textContent = savedAt ? `${ago((Date.now() - savedAt) / 1000)} 저장` : "";
}

function status(message, isError = false) {
  if (byId("status").textContent !== message) byId("status").textContent = message;
  byId("status").classList.toggle("error", isError);
}

async function get(path) {
  const response = await fetch(path);
  if (!response.ok) throw Object.assign(new Error(`${path}: ${await response.text()}`), { status: response.status });
  return response.text();
}

let table = params.get("table");
/** By the clock of the browser. */
let savedAt;
let listed;
let shown;
let note = "";
/** Rows that show their details, also after a refresh. */
const opened = new Set();

function search() {
  const filter = byId("filter");
  const text = filter.hidden ? "" : filter.value.trim().toLowerCase();
  const links = [...byId("tables").children];
  for (const link of links) link.hidden = !link.firstChild.textContent.toLowerCase().includes(text);
  byId("no-match").textContent = links.length && links.every((link) => link.hidden) ? "검색 결과가 없습니다." : "";
}
byId("filter").oninput = search;

const scrollToCurrent = () => byId("tables").querySelector("[aria-current]")?.scrollIntoView({ block: "nearest" });

/** Only on small screens, where the list would leave little room for the rest. */
byId("browse").onclick = ({ currentTarget }) => {
  currentTarget.ariaExpanded = String(currentTarget.ariaExpanded !== "true");
  scrollToCurrent();
};

/**
 * What each table is called: the symbol of its token, or its name in words. If
 * several are the same, the others get a number.
 */
function titles(tables) {
  const byTitle = Map.groupBy(tables, ({ name, token }) => token?.symbol ?? readable(name));
  return new Map([...byTitle].flatMap(([title, tables]) =>
    tables.map(({ name }, i) => [name, i ? `${title} (${i + 1})` : title])));
}

function showTables(tables) {
  const title = titles(tables);
  const byTable = new Map(tables.map((table) => [table.name, table]));
  const names = [...byTable.keys()].sort((a, b) => byName(title.get(a), title.get(b)));
  /** The symbol alone does not tell everyone which token it is. */
  const called = (name) => [title.get(name), element("small", "", byTable.get(name).token?.name ?? "")];
  choices("tables", "table", names, table, (name) => {
    const { rows } = byTable.get(name);
    const estimate = element("span", "rows", rows ? `약 ${compact.format(rows)}` : "");
    estimate.title = "PostgreSQL이 추정한 행 수";
    return [element("span", "", ...called(name)), estimate];
  });
  byId("filter").hidden = tables.length <= MANY_TABLES;
  search();
  byId("title").replaceChildren(...(table ? called(table) : ["저장된 이벤트"]));
  document.title = table ? `${title.get(table)} - rust-indexer` : "rust-indexer";
}

/** Nothing of a table may stay once it is gone. */
function forget() {
  shown = undefined;
  selected.clear();
  opened.clear();
  waiting.clear();
  main.hidden = true;
  for (const id of ["ranges", "recent", "latest"]) byId(id).replaceChildren();
}

async function refresh() {
  const tables = JSON.parse(await get("api/tables"));
  if (!tables.some(({ name }) => name === table)) {
    // The one with the most events.
    table = tables.sort((a, b) => b.rows - a.rows)[0]?.name;
    forget();
  }
  const { saved_ago } = tables.find(({ name }) => name === table) ?? {};
  savedAt = typeof saved_ago === "number" ? Date.now() - saved_ago * 1000 : undefined;
  // The list does not show this, and it is always different.
  const list = JSON.stringify(tables.map(({ saved_ago, ...table }) => table));
  if (list !== listed) {
    const isFirst = !listed;
    listed = list;
    keepFocus(() => showTables(tables));
    if (isFirst) scrollToCurrent();
  }
  if (!tables.length) {
    return status("아직 저장된 이벤트가 없습니다. 인덱서가 시작되면 표시됩니다.");
  }
  const text = await get(`api/events?${new URLSearchParams({ table, blocks })}`);
  // Often still the same, since the server keeps results for a while.
  if (text === shown) {
    for (const show of [...waiting.values()]) keepFocus(show);
    return status(note);
  }

  const events = JSON.parse(text);
  const seconds = CHAINS[events.chain]?.blockSeconds;
  if (!shown) {
    choices("ranges", "blocks", RANGES, blocks, (range) =>
      [seconds ? duration(range * seconds) : `${exact.format(range)}블록`]);
  }
  main.hidden = !events.blocks;
  if (events.blocks) {
    const { first, last } = events.blocks;
    note = `최근 ${exact.format(last - first + 1)}블록 (${span(events.blocks)})`;
    if (events.count === 0) note += "에는 이벤트가 없습니다.";
    else if (last - first + 1 < blocks) note += "만 저장되어 있어, 선택한 범위보다 짧습니다.";
    keepFocus(() => show(events));
    // Rows that are gone need no state.
    for (const id of opened) if (!byId(id)) opened.delete(id);
  } else {
    note = "아직 저장된 블록이 없습니다. 인덱서가 첫 구간을 저장하면 표시됩니다.";
  }
  status(note);
  shown = text;
}

async function run() {
  try {
    await refresh();
  } catch (error) {
    console.error(error);
    if (error.status === 404) forget();
    status("데이터를 불러오지 못했습니다. 30초 뒤에 다시 시도합니다.", true);
  }
  byId("loading").hidden = true;
  showSaved();
  setTimeout(run, REFRESH_MS);
}

run();
// Also while a request takes long.
setInterval(showSaved, REFRESH_MS);
