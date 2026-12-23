// Assemble public/data/pedali.json à partir des fichiers de résultats du projet.
// Source prioritaire : ../notebooks (vos résultats les plus récents). Repli : ./seed-data (résultats mesurés sur le cluster).
// Aucune connexion à Docker : on ne lit que des fichiers.
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const here = path.dirname(fileURLToPath(import.meta.url));
const root = path.resolve(here, "..");
const seedOnly = process.argv.includes("--seed"); // uniquement les résultats mesurés fournis avec le front-end
const dirs = [
  ...(seedOnly ? [] : [{ name: "notebooks", dir: path.resolve(root, "..", "notebooks") }]),
  { name: "seed-data", dir: path.join(root, "seed-data") },
];
const sources = {};

function load(file) {
  for (const { name, dir } of dirs) {
    const p = path.join(dir, file);
    if (fs.existsSync(p)) {
      sources[file] = name;
      return JSON.parse(fs.readFileSync(p, "utf8"));
    }
  }
  sources[file] = "absent";
  return null;
}
const j = (v) => (typeof v === "string" ? JSON.parse(v) : v);

const p2 = load("results_partie2.json");
const p3 = load("results_partie3.json");
const p4 = load("results_partie4.json");
const r1 = load("results_partie5_run1.json");
const r2 = load("results_partie5_run2.json");
const va = load("results_partie5_verify_avant.json");
const vp = load("results_partie5_verify_apres.json");
const g = load("results_partie6_graphframes.json");
const c = load("results_partie6_comparaison.json");
const kpi = load("frontend_kpi.json") || [];

// Stations : data/stations.json du projet (une ligne JSON par station), sinon copie fournie dans seed-data.
function loadStations() {
  const candidates = [
    { name: "data", file: path.resolve(root, "..", "data", "stations.json") },
    { name: "seed-data", file: path.join(root, "seed-data", "stations.json") },
  ];
  for (const { name, file } of candidates) {
    if (!fs.existsSync(file)) continue;
    const rows = fs.readFileSync(file, "utf8").split(/\r?\n/).filter((l) => l.trim()).map((l) => JSON.parse(l));
    sources["stations.json"] = name;
    return rows.map((r) => ({ id: r.station_id, name: r.name, city: r.city, district: r.district, zone: r.zone_type, capacity: r.capacity, lat: r.latitude, lon: r.longitude }));
  }
  sources["stations.json"] = "absent";
  return [];
}
const stations = loadStations();

const queries = (res, names) =>
  names
    .filter((n) => res && res[n])
    .map((n) => ({
      name: n,
      rows: res[n].lignes_lues,
      batches: res[n].batches,
      inRate: res[n].debit_entree_moy_lignes_s,
      procRate: res[n].debit_traitement_moy_lignes_s,
      medianMs: res[n].latence_microbatch_ms_mediane,
      p95Ms: res[n].latence_microbatch_ms_p95,
    }));

const out = {
  generatedAt: new Date().toISOString(),
  sources,
  batch: p2 && p3 && {
    revenueByCity: p2.revenue_by_city.map(([city, ca]) => ({ city, ca })).sort((a, b) => b.ca - a.ca),
    timings: [
      { name: "RDD", s: p3.revenue_rdd_s },
      { name: "Spark SQL", s: p3.revenue_sql_s },
      { name: "DataFrame", s: p3.revenue_df_s },
    ],
    udf: { rows: p3.big_rows, udf: p3.udf_big_s, native: p3.when_big_s },
    endedEvents: p2.ended_events,
    endedDistinct: p2.ended_distinct_trips,
    topStart: p2.top5_start_stations.map(([station, departs]) => ({ station, departs })),
    zoneKpi: j(p3.zone_kpi).map(([city, zone, trips, ca]) => ({ city, zone, trips, ca })),
  },
  streaming: p4 && {
    queries: queries(p4, ["console_raw", "bronze_raw", "late_monitor", "window_watermark", "counts_city_status"]),
    watermark: { accepted: p4.watermark_evenements_en_retard.acceptes_en_retard, ignored: p4.watermark_evenements_en_retard.ignores },
    watermarkExamples: p4.watermark_evenements_en_retard.exemples,
    bronzeFiles: p4.bronze_fichiers_json,
  },
  production: r1 && r2 && {
    run1: queries(r1, ["silver", "kpi", "rates", "sessions", "sessions_live"]),
    run2: queries(r2, ["silver", "kpi", "rates", "sessions", "sessions_live"]),
    resume: { before: r2.reprise.checkpoint_avant?.trips, startOfRun2: r2.reprise.startOffset_premier_batch?.trips, exact: r2.reprise.reprise_exacte },
    verify: [va, vp].filter(Boolean),
  },
  graph: g && {
    check: g.graph_check,
    selfLoops: g.boucles,
    counts: { roundtrips: g.allers_retours, loops3: g.boucles_3, commuter: g.pendulaires, corridors: g.corridors },
    examples: g.exemples,
    thresholds: g.seuils,
    reco: g.reco_structurelle,
    trucks: g.camions_structurels,
    peaks: g.reco_pointe,
    stationsToBalance: g.stations_a_reequilibrer,
    truckMoves: g.camions,
    scenarios: g.scenarios,
    timingsGraphFrames: g.timings,
  },
  comparison: c && {
    city: c.ville,
    pagerankVsOracle: c.pagerank_graphx_vs_oracle,
    top3: c.top3_pagerank_graphx,
    lowest: c.pagerank_le_plus_bas,
    components: c.composantes_par_ville,
    shortestPaths: c.plus_courts_chemins,
  },
  kpi,
  stations,
};

fs.mkdirSync(path.join(root, "public", "data"), { recursive: true });
fs.writeFileSync(path.join(root, "public", "data", "pedali.json"), JSON.stringify(out, null, 1));
console.log("pedali.json généré. Sources :", sources);
