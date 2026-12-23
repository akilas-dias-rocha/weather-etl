import * as duckdb from "https://cdn.jsdelivr.net/npm/@duckdb/duckdb-wasm@1.32.0/dist/duckdb-browser.mjs";

const PARQUET_FILES = ["fct_weather_daily", "mart_city_summary"];
const CITY_COLORS = {
  petrolina_pe: "#e67e22",
  juazeiro_ba: "#2980b9",
};
const CITY_NAMES = {
  petrolina_pe: "Petrolina/PE",
  juazeiro_ba: "Juazeiro/BA",
};

const statusEl = document.getElementById("status");
const cardsEl = document.getElementById("cards");
const tableBody = document.querySelector("#obs-table tbody");

function setStatus(state, text) {
  statusEl.dataset.state = state;
  statusEl.textContent = text;
}

async function openDatabase() {
  const bundles = duckdb.getJsDelivrBundles();
  const bundle = await duckdb.selectBundle(bundles);
  const workerUrl = URL.createObjectURL(
    new Blob([`importScripts("${bundle.mainWorker}");`], { type: "text/javascript" })
  );
  const worker = new Worker(workerUrl);
  const db = new duckdb.AsyncDuckDB(new duckdb.ConsoleLogger(), worker);
  await db.instantiate(bundle.mainModule, bundle.pthreadWorker);
  URL.revokeObjectURL(workerUrl);
  return db;
}

async function registerParquet(db, name) {
  const response = await fetch(`data/${name}.parquet`);
  if (!response.ok) {
    throw new Error(
      `data/${name}.parquet não encontrado (HTTP ${response.status}) — execute o DAG weather_etl`
    );
  }
  await db.registerFileBuffer(`${name}.parquet`, new Uint8Array(await response.arrayBuffer()));
}

function toRows(table) {
  const columns = table.schema.fields.map((field, i) => ({
    name: field.name,
    vector: table.getChildAt(i),
  }));
  const rows = [];
  for (let i = 0; i < table.numRows; i++) {
    const row = {};
    for (const column of columns) {
      row[column.name] = column.vector ? column.vector.get(i) : null;
    }
    rows.push(row);
  }
  return rows;
}

async function query(conn, sql) {
  return toRows(await conn.query(sql));
}

function fmt(value, digits = 1) {
  return value == null ? "—" : Number(value).toFixed(digits);
}

function renderCards(summaryRows) {
  cardsEl.innerHTML = summaryRows
    .map(
      (r) => `
      <article class="card">
        <h3>${r.city_name}/${r.state}</h3>
        <div class="metric">
          <span class="value">${fmt(r.avg_temp_c)}</span>
          <span class="label">temperatura média (°C)</span>
        </div>
        <ul>
          <li><b>${fmt(r.max_temp_c)}</b> máx · <b>${fmt(r.min_temp_c)}</b> mín</li>
          <li><b>${fmt(r.total_precip_mm)}</b> mm no período</li>
          <li><b>${r.days_observed}</b> dias (${r.first_day} → ${r.last_day})</li>
        </ul>
      </article>`
    )
    .join("");
}

function seriesFor(fctRows, dates, city, column) {
  const byDate = new Map(
    fctRows.filter((r) => r.city_slug === city).map((r) => [r.weather_date, r[column]])
  );
  return dates.map((d) => byDate.get(d) ?? null);
}

function renderCharts(fctRows) {
  const dates = [...new Set(fctRows.map((r) => r.weather_date))].sort();
  const cities = Object.keys(CITY_COLORS).filter((city) =>
    fctRows.some((r) => r.city_slug === city)
  );

  new Chart(document.getElementById("temp-chart"), {
    type: "line",
    data: {
      labels: dates,
      datasets: cities.map((city) => ({
        label: CITY_NAMES[city] ?? city,
        data: seriesFor(fctRows, dates, city, "avgtemp_c"),
        borderColor: CITY_COLORS[city],
        backgroundColor: CITY_COLORS[city],
        tension: 0.25,
        spanGaps: true,
      })),
    },
    options: {
      responsive: true,
      scales: { y: { title: { display: true, text: "°C" } } },
    },
  });

  new Chart(document.getElementById("precip-chart"), {
    type: "bar",
    data: {
      labels: dates,
      datasets: cities.map((city) => ({
        label: CITY_NAMES[city] ?? city,
        data: seriesFor(fctRows, dates, city, "totalprecip_mm"),
        backgroundColor: CITY_COLORS[city],
      })),
    },
    options: {
      responsive: true,
      scales: { y: { title: { display: true, text: "mm" }, beginAtZero: true } },
    },
  });
}

function renderTable(fctRows) {
  const recent = [...fctRows]
    .sort(
      (a, b) =>
        b.weather_date.localeCompare(a.weather_date) || a.city_slug.localeCompare(b.city_slug)
    )
    .slice(0, 10);

  tableBody.innerHTML = recent
    .map(
      (r) => `
      <tr>
        <td>${r.weather_date}</td>
        <td>${CITY_NAMES[r.city_slug] ?? r.city_slug}</td>
        <td>${fmt(r.maxtemp_c)}</td>
        <td>${fmt(r.mintemp_c)}</td>
        <td>${fmt(r.avgtemp_c)}</td>
        <td>${fmt(r.totalprecip_mm)}</td>
        <td>${r.condition ?? "—"}</td>
      </tr>`
    )
    .join("");
}

async function main() {
  setStatus("loading", "Carregando DuckDB…");
  const db = await openDatabase();
  const conn = await db.connect();

  for (const name of PARQUET_FILES) {
    setStatus("loading", `Carregando ${name}.parquet…`);
    await registerParquet(db, name);
  }

  setStatus("loading", "Consultando warehouse…");
  const summaryRows = await query(
    conn,
    `SELECT city_slug, city_name, state, days_observed,
            avg_temp_c, max_temp_c, min_temp_c, total_precip_mm,
            CAST(first_day AS VARCHAR) AS first_day,
            CAST(last_day AS VARCHAR) AS last_day
     FROM read_parquet('mart_city_summary.parquet')
     ORDER BY city_slug`
  );
  const fctRows = await query(
    conn,
    `SELECT CAST(weather_date AS VARCHAR) AS weather_date,
            city_slug, maxtemp_c, mintemp_c, avgtemp_c,
            totalprecip_mm, condition
     FROM read_parquet('fct_weather_daily.parquet')
     ORDER BY weather_date, city_slug`
  );

  if (fctRows.length === 0) {
    throw new Error("Warehouse vazio — execute o DAG weather_etl primeiro");
  }

  renderCards(summaryRows);
  renderCharts(fctRows);
  renderTable(fctRows);
  setStatus("ok", `Pronto · ${fctRows.length} registros`);
}

main().catch((err) => {
  console.error(err);
  setStatus("error", err.message ?? String(err));
});
