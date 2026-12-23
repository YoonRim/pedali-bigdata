#!/usr/bin/env python3
"""Générateur d'événements Pedali.ma (remplace le producer.py du professeur si vous ne l'avez pas).

Même interface :
    python3 producer/producer.py --mode file  --n 50000            -> data/trips_history.jsonl (+ data/stations.json)
    python3 producer/producer.py --mode kafka --rate 20            -> topic Kafka "trips" (20 événements/s)
Mode de développement sans Kafka (tests locaux) :
    python3 producer/producer.py --mode drip --rate 20 --out-dir /tmp/stream

Cas réels simulés : ~5 % d'événements en retard (jusqu'à 15 min), ~2 % de doublons (même trip_id et même status)
et 4 scénarios injectés, listés dans data/scenarios.json (utile pour vérifier la Partie 6) :
  1. flux pendulaires : résidentiel -> centre d'affaires le matin (6h-10h), sens inverse le soir (17h-21h) ;
  2. une station qui se vide en continu (S-CAS-042 : beaucoup de départs, jamais d'arrivée) ;
  3. une boucle touristique A -> B -> C -> A à Marrakech ;
  4. un véhicule (V-SC-0666) qui accumule les signalements de panne.
Temps : en mode kafka, event_time = heure d'émission et les durées sont compressées (--time-compress).
"""
import argparse, heapq, json, math, os, random, sys, time
from datetime import datetime, timedelta, timezone

CITIES = {  # code, nb stations, centre, poids du trafic
    "Casablanca": ("CAS", 160, (33.5731, -7.5898), 0.45),
    "Rabat": ("RAB", 100, (34.0209, -6.8416), 0.25),
    "Marrakech": ("MAR", 90, (31.6295, -7.9811), 0.20),
    "Tanger": ("TAN", 50, (35.7595, -5.8340), 0.10),
}
DISTRICTS = {"Casablanca": ["Maarif", "Ain Diab", "Anfa", "Sidi Maarouf", "Hay Hassani", "Ain Sebaa", "Bouskoura", "Derb Sultan"],
             "Rabat": ["Agdal", "Hassan", "Souissi", "Hay Riad", "Yacoub El Mansour", "Océan", "Medina", "Takaddoum"],
             "Marrakech": ["Gueliz", "Medina", "Hivernage", "Palmeraie", "Massira", "Daoudiate", "Targa", "Sidi Youssef"],
             "Tanger": ["Malabata", "Centre ville", "Iberia", "Marchan", "Boukhalef", "Charf", "Souani", "Medina"]}
ZONE_POP = {"gare": 4.0, "centre d'affaires": 3.0, "tourisme": 2.0, "université": 2.0, "plage": 1.5, "résidentiel": 1.0}
HOUR_W = [.2, .1, .1, .1, .2, .8, 3.5, 6, 7, 4, 2.5, 2.5, 3.5, 3.5, 2.5, 2.5, 3.5, 6, 7, 5, 2.5, 1.5, .8, .4]  # heures locales
TZ_OFFSET = timedelta(hours=1)           # Maroc : UTC+1 (novembre-décembre)
DAY0_LOCAL = datetime(2026, 11, 1)
VT = ["BIKE", "EBIKE", "SCOOTER"]
VT_CODE = {"BIKE": "BK", "EBIKE": "EB", "SCOOTER": "SC"}
PRICE = {"BIKE": 0.9, "EBIKE": 1.4, "SCOOTER": 1.2}      # MAD / minute
SPEED = {"BIKE": 12, "EBIKE": 18, "SCOOTER": 17}         # km/h
DRAIN_ID, FAULTY_VEHICLE = "S-CAS-042", "V-SC-0666"
CORRIDORS_PER_CITY = {"Casablanca": 8, "Rabat": 5, "Marrakech": 4, "Tanger": 3}


def make_stations():
    rng = random.Random(2026)
    out = []
    for city, (code, n, (lat, lon), _) in CITIES.items():
        tour = round(n * (.30 if city == "Marrakech" else .10))
        zones = (["gare"] * max(2, round(n * .04)) + ["université"] * round(n * .08)
                 + (["plage"] * round(n * .08) if city != "Marrakech" else [])
                 + ["centre d'affaires"] * round(n * .14) + ["tourisme"] * tour)
        zones += ["résidentiel"] * (n - len(zones))
        rng.shuffle(zones)
        zones[0] = "gare"                                   # S-xxx-001 = gare principale de la ville
        for i in range(1, n + 1):
            z = zones[i - 1]
            sid = f"S-{code}-{i:03d}"
            if sid == DRAIN_ID: z = "résidentiel"
            out.append({"station_id": sid,
                        "name": f"Gare principale {city}" if i == 1 else f"Station {city} {i}",
                        "city": city, "district": rng.choice(DISTRICTS[city]), "zone_type": z,
                        "capacity": 20 if sid == DRAIN_ID else rng.choice([10, 15, 20, 25, 30]),
                        "latitude": round(lat + rng.uniform(-.06, .06), 6),
                        "longitude": round(lon + rng.uniform(-.06, .06), 6)})
    return out


def load_stations(path):
    txt = open(path, encoding="utf-8").read().strip()
    return json.loads(txt) if txt.startswith("[") else [json.loads(l) for l in txt.splitlines() if l.strip()]


class Sim:
    def __init__(self, stations, seed, n_users):
        self.rng = random.Random(seed)
        self.n_users = n_users
        self.by_city = {c: [s for s in stations if s["city"] == c] for c in CITIES}
        self.ids = {s["station_id"]: s for s in stations}
        self.trip_n, self.late_n = 0, 0
        r = random.Random(99)                                # scénarios déterministes pour un référentiel donné
        self.drain = DRAIN_ID if DRAIN_ID in self.ids else r.choice([s["station_id"] for s in self.by_city["Casablanca"] if s["zone_type"] == "résidentiel"])
        self.corridors = {}
        for c in CITIES:
            res = [s["station_id"] for s in self.by_city[c] if s["zone_type"] == "résidentiel" and s["station_id"] != self.drain]
            biz = [s["station_id"] for s in self.by_city[c] if s["zone_type"] == "centre d'affaires"]
            k = min(CORRIDORS_PER_CITY[c], len(res), len(biz))
            self.corridors[c] = list(zip(r.sample(res, k), r.sample(biz, k)))
        tour = [s["station_id"] for s in self.by_city["Marrakech"] if s["zone_type"] == "tourisme"]
        self.loop = r.sample(tour, 3)
        self.faulty = FAULTY_VEHICLE
        self.weights = {}
        for c, lst in self.by_city.items():
            w = [ZONE_POP.get(s["zone_type"], 1.0) * r.lognormvariate(0, .5) for s in lst]
            self.weights[c] = (lst, w)

    def scenarios(self):
        return {"drain_station": self.drain, "tourist_loop": self.loop, "faulty_vehicle": self.faulty,
                "commuter_corridors": {c: [{"residential": a, "business": b} for a, b in v] for c, v in self.corridors.items()},
                "note": "morning(6-10h): residential -> business ; evening(17-21h): business -> residential (heure locale UTC+1)"}

    def pick(self, city, exclude=()):
        lst, w = self.weights[city]
        while True:
            s = self.rng.choices(lst, w)[0]["station_id"]
            if s != self.drain and s not in exclude:     # la station qui se vide ne reçoit jamais de véhicule
                return s

    def _spec(self, city, start, end, user, vt=None, vehicle=None, fate=None, duration=None):
        self.trip_n += 1
        rng = self.rng
        vt = vt or rng.choice(VT)
        fate = fate or rng.choices(["ended", "cancelled", "fault"], [.88, .08, .04])[0]
        d = duration or int(rng.triangular(240, 3600, 900))
        return {"trip_id": f"T-{self.trip_n:08d}", "user_id": user, "vehicle_type": vt,
                "vehicle_id": vehicle or f"V-{VT_CODE[vt]}-{rng.randint(1, 999):04d}",
                "start": start, "end": end, "city": city, "fate": fate, "duration": d,
                "battery": None if vt == "BIKE" else rng.randint(20, 100)}

    def _timeline(self, spec, t_off):
        """Événements d'un trajet : liste (offset_s, dict). Renvoie aussi l'offset de fin."""
        rng, ev = self.rng, []
        base = {"trip_id": spec["trip_id"], "user_id": spec["user_id"], "vehicle_id": spec["vehicle_id"],
                "vehicle_type": spec["vehicle_type"], "start_station": spec["start"], "end_station": None,
                "city": spec["city"], "status": None, "duration_s": None, "distance_km": None,
                "battery_pct": spec["battery"], "price_mad": None, "event_time": None}
        ev.append((t_off, dict(base, status="RESERVED")))
        if spec["fate"] == "cancelled":
            t_end = t_off + rng.randint(30, 300)
            ev.append((t_end, dict(base, status="CANCELLED")))
            return ev, t_end
        t_unl = t_off + rng.randint(30, 300)
        ev.append((t_unl, dict(base, status="UNLOCKED")))
        if spec["fate"] == "fault":
            t_end = t_unl + rng.randint(60, 600)
            ev.append((t_end, dict(base, status="FAULT_REPORTED")))
            return ev, t_end
        d = spec["duration"]
        km = round(d / 3600 * SPEED[spec["vehicle_type"]] * rng.uniform(.8, 1.2), 1)
        t_end = t_unl + d
        e = dict(base, status="ENDED", end_station=spec["end"], duration_s=d, distance_km=km,
                 price_mad=round(5 + PRICE[spec["vehicle_type"]] * d / 60, 2))
        if spec["battery"] is not None: e["battery_pct"] = max(5, spec["battery"] - int(km * 2))
        ev.append((t_end, e))
        return ev, t_end

    def seed(self, local_hour):
        """Un « tirage » : un trajet, une chaîne de trajets d'un même utilisateur, ou une boucle touristique.
        Renvoie une liste (offset_s, événement) triable."""
        rng = self.rng
        city = rng.choices(list(CITIES), [c[3] for c in CITIES.values()])[0]
        user = f"U-{rng.randint(20000, 20000 + self.n_users)}"
        specs, p = [], rng.random()
        if city == "Casablanca" and p < .05:                                   # 2. station qui se vide
            specs.append(self._spec(city, self.drain, self.pick(city), user, fate="ended"))
        elif city == "Casablanca" and p < .075:                                # 4. véhicule en panne chronique
            specs.append(self._spec(city, self.pick(city), self.pick(city), user, vt="SCOOTER", vehicle=self.faulty, fate="fault"))
        elif city == "Marrakech" and 10 <= local_hour < 17 and p < .12:        # 3. boucle touristique A->B->C->A
            a, b, c = self.loop
            specs = [self._spec(city, x, y, user, fate="ended", duration=rng.randint(300, 900)) for x, y in ((a, b), (b, c), (c, a))]
        elif 6 <= local_hour < 10 and p < .35 and self.corridors[city]:        # 1. flux pendulaires (matin)
            a, b = rng.choice(self.corridors[city])
            specs.append(self._spec(city, a, b, user, fate="ended"))
        elif 17 <= local_hour < 21 and p < .35 and self.corridors[city]:       # 1. flux pendulaires (soir)
            a, b = rng.choice(self.corridors[city])
            specs.append(self._spec(city, b, a, user, fate="ended"))
        else:
            s = self.pick(city)
            specs.append(self._spec(city, s, s if rng.random() < .02 else self.pick(city, (s,)), user))   # ~2 % de boucles s -> s
        out, t_off, chained = [], 0, False
        for i, sp in enumerate(specs):
            evs, t_end = self._timeline(sp, t_off)
            out += evs
            t_off = t_end + rng.randint(40, 200)                                # moins de 5 min : même session
        # trajets enchaînés (utilisateur qui repart de sa station d'arrivée) : ~15 %
        last = specs[-1]
        while len(specs) < 4 and last["fate"] == "ended" and last["end"] and rng.random() < .15 and len(specs) == len(set(s["trip_id"] for s in specs)):
            nxt = self._spec(city, last["end"], self.pick(city, (last["end"],)), user)
            evs, t_end = self._timeline(nxt, t_off)
            out += evs; specs.append(nxt); last = nxt
            t_off = t_end + rng.randint(40, 200)
        return sorted(out, key=lambda x: x[0])

    def late_demo(self, now_utc):
        """Événements de démonstration du watermark (retards de 15, 5 puis 25 min, en boucle). Un retard de 25 min est toujours
        ignoré avec un watermark de 10 min ; 15 min dépend de la position dans la fenêtre ; 5 min est toujours accepté."""
        self.late_n += 1
        late_min = (15, 5, 25)[(self.late_n - 1) % 3]
        city = "Casablanca"
        e = {"trip_id": f"T-LATE-{self.late_n:04d}", "user_id": "U-LATE", "vehicle_id": "V-BK-0001", "vehicle_type": "BIKE",
             "start_station": "S-CAS-010", "end_station": "S-CAS-020", "city": city, "status": "ENDED", "duration_s": 600,
             "distance_km": 2.0, "battery_pct": None, "price_mad": 14.0,
             "event_time": (now_utc - timedelta(minutes=late_min)).strftime("%Y-%m-%dT%H:%M:%SZ")}
        return e, late_min


def iso(dt): return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def local_hour_of(utc_dt): return (utc_dt + TZ_OFFSET).hour


def run_file(sim, a):
    rng, events, count = sim.rng, [], 0
    while count < a.n:
        day = rng.randint(0, a.days - 1)
        hour = rng.choices(range(24), HOUR_W)[0]
        local = DAY0_LOCAL + timedelta(days=day, hours=hour, minutes=rng.randint(0, 59), seconds=rng.randint(0, 59))
        t0 = (local - TZ_OFFSET).replace(tzinfo=timezone.utc)
        for off, e in sim.seed(hour):
            arrival = t0 + timedelta(seconds=off)
            ts = arrival - timedelta(seconds=rng.randint(60, 900)) if rng.random() < .05 else arrival   # événement en retard
            e["event_time"] = iso(ts)
            events.append((arrival, e)); count += 1
    events.sort(key=lambda x: x[0])
    events = events[:a.n]
    os.makedirs(os.path.dirname(os.path.abspath(a.out)), exist_ok=True)
    nd = 0
    with open(a.out, "w", encoding="utf-8") as f:
        for _, e in events:
            line = json.dumps(e, ensure_ascii=False)
            f.write(line + "\n")
            if rng.random() < .02: f.write(line + "\n"); nd += 1                                    # doublon exact
    print(f"{len(events)} événements (+{nd} doublons) écrits dans {a.out}")


def run_stream(sim, a, sink):
    rng, heap, seq, emitted, t_start = sim.rng, [], 0, 0, time.time()
    interval, nxt, last_log = 1.0 / a.rate, time.time(), time.time()
    try:
        while True:
            now = time.time()
            if (a.n and emitted >= a.n) or (a.duration and now - t_start >= a.duration): break
            if a.late_every and emitted and emitted % a.late_every == 0 and not getattr(sim, "_late_done", None) == emitted:
                sim._late_done = emitted
                e, lm = sim.late_demo(datetime.now(timezone.utc))
                sink.send(e); emitted += 1
                print(f"[late-demo] {e['trip_id']} envoyé avec event_time = maintenant - {lm} min ({e['event_time']})", flush=True)
            if heap and heap[0][0] <= now:
                _, _, e = heapq.heappop(heap)
            else:
                lh = local_hour_of(datetime.now(timezone.utc))
                for off, ev in sim.seed(lh):
                    seq += 1
                    heapq.heappush(heap, (now + off / a.time_compress, seq, ev))
                _, _, e = heapq.heappop(heap)
            ts = datetime.now(timezone.utc)
            if rng.random() < .05: ts -= timedelta(seconds=rng.randint(60, 900))                    # retard
            e = dict(e, event_time=iso(ts))
            sink.send(e); emitted += 1
            if rng.random() < .02: sink.send(e); emitted += 1                                       # doublon
            nxt += interval
            if nxt > time.time(): time.sleep(nxt - time.time())
            if time.time() - last_log >= 10:
                print(f"[{int(time.time() - t_start)} s] {emitted} événements émis ({emitted / (time.time() - t_start):.1f}/s)", flush=True)
                last_log = time.time()
    except KeyboardInterrupt:
        pass
    sink.close()
    print(f"Terminé : {emitted} événements en {time.time() - t_start:.0f} s")


class KafkaSink:
    def __init__(self, bootstrap, topic):
        from kafka import KafkaProducer
        self.topic = topic
        self.p = KafkaProducer(bootstrap_servers=bootstrap, linger_ms=20, acks="all",
                               key_serializer=lambda k: k.encode(), value_serializer=lambda v: json.dumps(v).encode())
    def send(self, e): self.p.send(self.topic, key=e["trip_id"], value=e)
    def close(self): self.p.flush(); self.p.close()


class DripSink:                                       # tests locaux : un petit fichier JSON par seconde
    def __init__(self, out_dir):
        self.dir, self.buf, self.last, self.n = out_dir, [], time.time(), 0
        os.makedirs(out_dir, exist_ok=True)
    def send(self, e):
        self.buf.append(json.dumps(e))
        if time.time() - self.last >= 1: self.flush()
    def flush(self):
        if self.buf:
            self.n += 1
            tmp, final = f"{self.dir}/.tmp{self.n}", f"{self.dir}/part-{self.n:06d}.json"
            open(tmp, "w").write("\n".join(self.buf) + "\n"); os.rename(tmp, final)
        self.buf, self.last = [], time.time()
    def close(self): self.flush()


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--mode", choices=["file", "kafka", "drip", "stations"], required=True)
    ap.add_argument("--n", type=int, default=0, help="nombre d'événements (file : 50000 par défaut)")
    ap.add_argument("--rate", type=float, default=20, help="événements par seconde (kafka/drip)")
    ap.add_argument("--duration", type=int, default=0, help="arrêt après N secondes (kafka/drip)")
    ap.add_argument("--days", type=int, default=14, help="période couverte en mode file")
    ap.add_argument("--stations", default="data/stations.json")
    ap.add_argument("--out", default="data/trips_history.jsonl")
    ap.add_argument("--out-dir", default="/tmp/pedali_stream")
    ap.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP", "localhost:29092"))
    ap.add_argument("--topic", default="trips")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--users", type=int, default=3000)
    ap.add_argument("--time-compress", type=float, default=30, help="mode kafka : durées divisées par ce facteur")
    ap.add_argument("--late-every", type=int, default=400, help="mode kafka : un événement de démo watermark tous les N (0 = aucun)")
    a = ap.parse_args()
    if a.mode == "file" and not a.n: a.n = 50000
    if not os.path.exists(a.stations) or a.mode == "stations":
        os.makedirs(os.path.dirname(os.path.abspath(a.stations)), exist_ok=True)
        with open(a.stations, "w", encoding="utf-8") as f:
            for s in make_stations(): f.write(json.dumps(s, ensure_ascii=False) + "\n")
        print(f"{a.stations} généré (400 stations)")
        if a.mode == "stations": return
    sim = Sim(load_stations(a.stations), a.seed, a.users)
    with open(os.path.join(os.path.dirname(os.path.abspath(a.stations)), "scenarios.json"), "w", encoding="utf-8") as f:
        json.dump(sim.scenarios(), f, indent=2, ensure_ascii=False)
    if a.mode == "file": run_file(sim, a)
    elif a.mode == "kafka": run_stream(sim, a, KafkaSink(a.bootstrap, a.topic))
    else: run_stream(sim, a, DripSink(a.out_dir))


if __name__ == "__main__":
    main()
