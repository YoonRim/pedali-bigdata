import React, { useEffect, useMemo, useState } from "react";
import { Bar, BarChart, Cell, CartesianGrid, Line, LineChart, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";

/* Couleurs des villes : ordre fixe, palette validée (daltonisme, contraste, adjacence). */
const CITIES = ["Casablanca", "Rabat", "Marrakech", "Tanger"];
const CC = { Casablanca: "#257de0", Rabat: "#f47230", Marrakech: "#00b894", Tanger: "#f2a600" };
const PREFIX = { "S-CAS": "Casablanca", "S-RAB": "Rabat", "S-MAR": "Marrakech", "S-TAN": "Tanger" };
const INK = "#0f1a36";
const GRID = "#e6eaf1";
const AXIS = "#5b6784";

const nf = (v, d = 0) => (v == null || Number.isNaN(v) ? "-" : Number(v).toLocaleString("fr-FR", { maximumFractionDigits: d, minimumFractionDigits: d }));
const hhmm = (s) => s.slice(11, 16);
const cityOf = (station) => PREFIX[station.slice(0, 5)];

const Ic = {
  check: <svg width="16" height="16" viewBox="0 0 16 16" fill="none"><circle cx="8" cy="8" r="7" stroke="currentColor" strokeWidth="1.5" /><path d="M5 8.2l2 2L11 6" stroke="currentColor" strokeWidth="1.6" strokeLinecap="round" strokeLinejoin="round" /></svg>,
  warn: <svg width="16" height="16" viewBox="0 0 16 16" fill="none"><path d="M8 1.8l6.4 11.4H1.6L8 1.8z" stroke="currentColor" strokeWidth="1.5" strokeLinejoin="round" /><path d="M8 6.4v3M8 11.2v.1" stroke="currentColor" strokeWidth="1.6" strokeLinecap="round" /></svg>,
  up: <svg width="11" height="11" viewBox="0 0 12 12"><path d="M6 2l4 5H2z" fill="currentColor" /></svg>,
  down: <svg width="11" height="11" viewBox="0 0 12 12"><path d="M6 10L2 5h8z" fill="currentColor" /></svg>,
  truck: <svg width="13" height="13" viewBox="0 0 16 16" fill="none" style={{ verticalAlign: "-2px", marginRight: 4 }}><path d="M1.5 4h8v7h-8zM9.5 7h3l2 2v2h-5z" stroke="currentColor" strokeWidth="1.4" strokeLinejoin="round" /><circle cx="4.5" cy="12" r="1.3" fill="currentColor" /><circle cx="11.5" cy="12" r="1.3" fill="currentColor" /></svg>,
};

const agg = (rows) => {
  const trips = rows.reduce((a, r) => a + r.nb_trajets_termines, 0);
  const ca = rows.reduce((a, r) => a + r.ca_mad, 0);
  const dur = trips ? rows.reduce((a, r) => a + r.duree_moyenne_s * r.nb_trajets_termines, 0) / trips : null;
  return { trips, ca, dur, perTrip: trips ? ca / trips : null };
};

function Tip({ active, payload, label, unit = "" }) {
  if (!active || !payload?.length) return null;
  return (
    <div className="tip">
      <b>{label}</b>
      {payload.filter((p) => p.value != null).map((p) => (
        <div key={p.dataKey}><i style={{ background: p.color || p.payload?.fill }} />{p.name} : {nf(p.value, 0)}{unit}</div>
      ))}
    </div>
  );
}

function Kpi({ label, value, unit, delta, series }) {
  const has = delta != null && Number.isFinite(delta);
  return (
    <div className="card kpi s3">
      <div className="lab">{label}</div>
      <div className="val">{value}{unit && <small>{unit}</small>}</div>
      <div className="row">
        <div>
          {has
            ? <span className="delta">{delta >= 0 ? Ic.up : Ic.down}{delta >= 0 ? "+" : "-"}{nf(Math.abs(delta), 1)} %</span>
            : <span className="delta na">Première fenêtre</span>}
          {has && <div className="cmp">vs fenêtre précédente</div>}
        </div>
        <div className="spark">
          <ResponsiveContainer width="100%" height="100%">
            <LineChart data={series} margin={{ top: 4, right: 6, bottom: 4, left: 6 }}>
              <YAxis hide domain={["dataMin", "dataMax"]} />
              <Line isAnimationActive={false} type="monotone" dataKey="v" stroke={INK} strokeWidth={2}
                dot={({ cx, cy, index, payload }) => (payload.sel ? <circle key={index} cx={cx} cy={cy} r={4} fill={INK} stroke="#fff" strokeWidth={2} /> : <g key={index} />)} />
            </LineChart>
          </ResponsiveContainer>
        </div>
      </div>
    </div>
  );
}

export default function App() {
  const [d, setD] = useState(null);
  const [err, setErr] = useState(null);
  const q = new URLSearchParams(window.location.search);
  const [city, setCity] = useState(["Toutes", ...CITIES].includes(q.get("ville")) ? q.get("ville") : "Toutes");
  const [win, setWin] = useState(null);
  const [view, setView] = useState("chart");

  useEffect(() => {
    fetch("/data/pedali.json").then((r) => { if (!r.ok) throw new Error(r.status); return r.json(); }).then(setD).catch((e) => setErr(String(e)));
  }, []);

  const all = city === "Toutes";
  const kpi = useMemo(() => d?.kpi || [], [d]);
  const windows = useMemo(() => [...new Set(kpi.map((r) => r.window_start))].sort(), [kpi]);
  const cur = win && windows.includes(win) ? win : windows[windows.length - 1];
  const idx = windows.indexOf(cur);
  const keep = (c) => all || c === city;

  const perWindow = useMemo(
    () => windows.map((w) => ({ w, ...agg(kpi.filter((r) => r.window_start === w && (all || r.city === city))) })),
    [kpi, windows, city, all],
  );

  if (err) return <div className="wrap"><div className="card s12">Impossible de charger les données ({err}). Lancez <code>npm run sync</code>.</div></div>;
  if (!d) return <div className="wrap"><div className="card s12">Chargement…</div></div>;
  if (!windows.length) return <div className="wrap"><div className="card s12">Aucune ligne KPI Gold. Lancez <code>npm run sync</code> après avoir exporté les KPI.</div></div>;

  const now = perWindow[idx];
  const prev = idx > 0 ? perWindow[idx - 1] : null;
  const pct = (a, b) => (prev && b ? ((a - b) / b) * 100 : null);
  const spark = (f) => perWindow.map((p, i) => ({ v: f(p), sel: i === idx }));
  const winLabel = (w) => hhmm(w) + "–" + hhmm(kpi.find((r) => r.window_start === w).window_end);

  const activity = windows.map((w) => {
    const row = { label: winLabel(w), w };
    CITIES.forEach((c) => { const r = kpi.find((x) => x.window_start === w && x.city === c); row[c] = r ? r.nb_trajets_termines : null; });
    return row;
  });
  const shown = all ? CITIES : [city];

  const rev = (d.batch?.revenueByCity || []).slice().sort((a, b) => b.ca - a.ca);
  const revTotal = rev.reduce((a, r) => a + r.ca, 0);
  const zonesMap = {};
  (d.batch?.zoneKpi || []).forEach((r) => {
    if (!keep(r.city)) return;
    zonesMap[r.zone] ||= { zone: r.zone, total: 0 };
    zonesMap[r.zone][r.city] = r.ca;
    zonesMap[r.zone].total += r.ca;
  });
  const zones = Object.values(zonesMap).sort((a, b) => b.total - a.total);

  const topAll = d.batch?.topStart || [];
  const top = topAll.filter((r) => all || cityOf(r.station) === city);
  const topMax = Math.max(1, ...topAll.map((r) => r.departs));
  const alerts = (d.graph?.reco || []).filter((r) => all || r.city === city);
  const verify = d.production?.verify?.[d.production.verify.length - 1];
  const healthy = d.production?.resume?.exact && verify?.silver_doublons_trip_id_status === 0;
  const scen = d.graph?.scenarios || [];
  const wm = d.streaming?.watermark;
  const dayLabel = new Date(cur.replace(" ", "T")).toLocaleDateString("fr-FR", { weekday: "long", day: "numeric", month: "long", year: "numeric" });

  return (
    <>
      <header className="top">
        <div className="top-in">
          <div className="brand"><b>Pedali.ma</b><span>Exploitation</span></div>
          <div className="seg" role="group" aria-label="Ville">
            {["Toutes", ...CITIES].map((c) => (
              <button key={c} className={c === city ? "on" : ""} onClick={() => setCity(c)}>
                {c !== "Toutes" && <span className="dot" style={{ background: CC[c] }} />}{c}
              </button>
            ))}
          </div>
          <div className="spacer" />
          <div className={"status " + (healthy ? "ok" : "bad")}>{healthy ? Ic.check : Ic.warn}{healthy ? "Pipeline sain" : "Pipeline à vérifier"}</div>
        </div>
      </header>

      <div className="bar2">
        <h1>Activité du réseau</h1>
        <span className="day">{dayLabel}</span>
        <div className="spacer" />
        <div className="seg light" role="group" aria-label="Fenêtre de 10 minutes">
          {windows.map((w) => <button key={w} className={w === cur ? "on" : ""} onClick={() => setWin(w)}>{winLabel(w)}</button>)}
        </div>
      </div>

      <main className="wrap">
        <Kpi label="Trajets terminés" value={nf(now.trips)} delta={pct(now.trips, prev?.trips)} series={spark((p) => p.trips)} />
        <Kpi label="Chiffre d'affaires" value={nf(now.ca / 1000, 1)} unit="k MAD" delta={pct(now.ca, prev?.ca)} series={spark((p) => p.ca)} />
        <Kpi label="Durée moyenne d'un trajet" value={nf(now.dur / 60, 1)} unit="min" delta={pct(now.dur, prev?.dur)} series={spark((p) => p.dur)} />
        <Kpi label="Revenu par trajet" value={nf(now.perTrip, 1)} unit="MAD" delta={pct(now.perTrip, prev?.perTrip)} series={spark((p) => p.perTrip)} />

        <section className="card s8">
          <div className="head">
            <div><h2>Trajets terminés par fenêtre de 10 minutes</h2><p className="sub">Table Gold des KPI, par ville. La fenêtre choisie est mise en avant.</p></div>
            <div className="mini">
              <button className={view === "chart" ? "on" : ""} onClick={() => setView("chart")}>Graphique</button>
              <button className={view === "table" ? "on" : ""} onClick={() => setView("table")}>Tableau</button>
            </div>
          </div>
          {view === "chart" ? (
            <>
              <ResponsiveContainer width="100%" height={330}>
                <BarChart data={activity} barGap={2} barCategoryGap="22%" margin={{ top: 8, right: 4, left: -8, bottom: 0 }}>
                  <CartesianGrid stroke={GRID} vertical={false} />
                  <XAxis dataKey="label" tickLine={false} axisLine={{ stroke: GRID }} tick={{ fill: AXIS, fontSize: 12.5 }} />
                  <YAxis tickLine={false} axisLine={false} tick={{ fill: AXIS, fontSize: 12.5 }} tickFormatter={(v) => nf(v)} />
                  <Tooltip cursor={{ fill: "rgba(15,26,54,.05)" }} content={<Tip unit=" trajets" />} />
                  {shown.map((c) => (
                    <Bar key={c} isAnimationActive={false} dataKey={c} name={c} fill={CC[c]} radius={[4, 4, 0, 0]} stroke="#fff" strokeWidth={2}>
                      {activity.map((a) => <Cell key={a.w} fillOpacity={a.w === cur ? 1 : 0.4} />)}
                    </Bar>
                  ))}
                </BarChart>
              </ResponsiveContainer>
              <div className="legend">{shown.map((c) => <span key={c}><i style={{ background: CC[c] }} />{c}</span>)}</div>
            </>
          ) : (
            <table>
              <thead><tr><th>Fenêtre</th>{shown.map((c) => <th key={c} className="n">{c}</th>)}</tr></thead>
              <tbody>{activity.map((a) => <tr key={a.w} className={a.w === cur ? "sel" : ""}><td>{a.label}</td>{shown.map((c) => <td key={c} className="n">{nf(a[c])}</td>)}</tr>)}</tbody>
            </table>
          )}
        </section>

        <section className="card s4">
          <div className="head"><div><h2>Chiffre d'affaires par ville</h2><p className="sub">Cumul de l'analyse batch, en MAD.</p></div></div>
          <div className="list">
            {rev.map((r) => (
              <div className="li rank" key={r.city} style={{ opacity: keep(r.city) ? 1 : 0.38 }}>
                <span className="dotc" style={{ background: CC[r.city] }} />
                <span className="name">{r.city}</span>
                <div className="track"><div className="fill" style={{ width: (r.ca / rev[0].ca) * 100 + "%", background: CC[r.city] }} /></div>
                <span className="num">{nf(r.ca)}</span>
                <span className="pct">{nf((r.ca / revTotal) * 100, 0)} %</span>
              </div>
            ))}
          </div>
          <p className="note">Total : {nf(revTotal)} MAD sur {nf(d.batch?.endedEvents)} événements de fin de trajet.</p>
          <h2 style={{ marginTop: 18 }}>Fenêtre {winLabel(cur)}</h2>
          <table style={{ marginTop: 6 }}>
            <thead><tr><th>Ville</th><th className="n">Trajets</th><th className="n">CA (MAD)</th></tr></thead>
            <tbody>{CITIES.map((c) => { const r = kpi.find((x) => x.window_start === cur && x.city === c); return (
              <tr key={c} className={c === city ? "sel" : ""}><td>{c}</td><td className="n">{nf(r?.nb_trajets_termines)}</td><td className="n">{nf(r?.ca_mad)}</td></tr>); })}</tbody>
          </table>
        </section>

        <section className="card s4">
          <div className="head"><div><h2>Chiffre d'affaires par zone</h2><p className="sub">{all ? "Réparti par ville" : city}, en milliers de MAD.</p></div></div>
          <ResponsiveContainer width="100%" height={250}>
            <BarChart data={zones} layout="vertical" margin={{ top: 0, right: 12, left: 0, bottom: 0 }} barCategoryGap="28%">
              <CartesianGrid stroke={GRID} horizontal={false} />
              <XAxis type="number" tickLine={false} axisLine={false} tick={{ fill: AXIS, fontSize: 12 }} tickFormatter={(v) => nf(v / 1000)} />
              <YAxis type="category" dataKey="zone" width={108} tickLine={false} axisLine={false} tick={{ fill: INK, fontSize: 12.5 }} />
              <Tooltip cursor={{ fill: "rgba(15,26,54,.05)" }} content={<Tip unit=" MAD" />} />
              {shown.map((c, i) => <Bar key={c} isAnimationActive={false} stackId="z" dataKey={c} name={c} fill={CC[c]} stroke="#fff" strokeWidth={2} radius={i === shown.length - 1 ? [0, 4, 4, 0] : 0} />)}
            </BarChart>
          </ResponsiveContainer>
          {all && <div className="legend">{CITIES.map((c) => <span key={c}><i style={{ background: CC[c] }} />{c}</span>)}</div>}
        </section>

        <section className="card s4">
          <div className="head"><div><h2>Stations les plus sollicitées</h2><p className="sub">Départs sur la période analysée.</p></div></div>
          {top.length ? (
            <div className="list">
              {top.map((r) => (
                <div className="li stn" key={r.station}>
                  <span className="dotc" style={{ background: CC[cityOf(r.station)] }} />
                  <span className="name">{r.station}</span>
                  <div className="track"><div className="fill" style={{ width: (r.departs / topMax) * 100 + "%", background: CC[cityOf(r.station)] }} /></div>
                  <span className="num">{nf(r.departs)}</span>
                  <span>{r.station === "S-CAS-042" && <span className="flag">se vide</span>}</span>
                </div>
              ))}
            </div>
          ) : <div className="empty">Aucune station de {city} dans le top 5 du réseau.</div>}
        </section>

        <section className="card s4">
          <div className="head"><div><h2>Rééquilibrage à prévoir</h2><p className="sub">Déséquilibre structurel, par priorité.</p></div></div>
          {alerts.length ? (
            <div className="list">
              {alerts.map((r) => (
                <div className="li alert" key={r.station}>
                  <span className="name">{r.station}</span>
                  <span style={{ color: "var(--muted)" }}>{{ reapprovisionner: "Réapprovisionner", delester: "Délester" }[r.action] || r.action}</span>
                  <span className={"chip" + (r.priorite === "haute" ? " hi" : "")}>{r.priorite}</span>
                  <span className="qty">{r.quantite}</span>
                </div>
              ))}
            </div>
          ) : <div className="empty">Aucune alerte à {city}.</div>}
          <p className="note">{Ic.truck}{d.graph?.stationsToBalance} stations signalées sur le réseau, {d.graph?.truckMoves} mouvements de camion proposés.</p>
        </section>

        <section className="card s12">
          <div className="head"><div><h2>Santé du pipeline</h2><p className="sub">Contrôles issus des parties 4 à 6.</p></div></div>
          <div className="health">
            <div className="hl">{Ic.check}<div><b>{d.production?.resume?.exact ? "Reprise exacte" : "À vérifier"}</b><span>offsets Kafka identiques après l'arrêt</span></div></div>
            <div className="hl">{Ic.check}<div><b>{verify ? nf(verify.silver_doublons_trip_id_status) : "-"} doublon</b><span>dans Silver sur (trip_id, statut)</span></div></div>
            <div className="hl">{Ic.check}<div><b>{verify ? nf(verify.gold_versions) : "-"} versions</b><span>de la table Gold, historique Delta conservé</span></div></div>
            <div className="hl">{Ic.check}<div><b>{wm ? `${wm.accepted} / ${wm.ignored}` : "-"}</b><span>événements tardifs acceptés / ignorés</span></div></div>
            <div className="hl">{Ic.check}<div><b>{scen.filter((s) => s.ok).length} / {scen.length}</b><span>scénarios injectés retrouvés dans le graphe</span></div></div>
          </div>
        </section>
      </main>
      <div className="foot">Données générées le {new Date(d.generatedAt).toLocaleString("fr-FR")}. Source : {[...new Set(Object.values(d.sources))].join(", ")}.</div>
    </>
  );
}
