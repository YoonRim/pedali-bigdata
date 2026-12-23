"""Génère src/data/maroc.json (chemins SVG des 12 régions du Maroc) à partir de tools/maroc-regions.geojson.
Source : geoBoundaries gbOpen, MAR ADM1 (licence CC BY 4.0, https://www.geoboundaries.org).
Usage (facultatif, le résultat est déjà fourni) : python tools/build-map.py   (nécessite shapely)
"""
import json, math, os
from shapely.geometry import shape

HERE = os.path.dirname(os.path.abspath(__file__))
NAMES = {  # noms officiels en français
    "MA-01": "Tanger-Tétouan-Al Hoceïma", "MA-02": "L'Oriental", "MA-03": "Fès-Meknès", "MA-04": "Rabat-Salé-Kénitra",
    "MA-05": "Béni Mellal-Khénifra", "MA-06": "Casablanca-Settat", "MA-07": "Marrakech-Safi", "MA-08": "Drâa-Tafilalet",
    "MA-09": "Souss-Massa", "MA-10": "Guelmim-Oued Noun", "MA-11": "Laâyoune-Sakia El Hamra", "MA-12": "Dakhla-Oued Ed-Dahab",
}
W = 600.0
mx = lambda lon: math.radians(lon)
my = lambda lat: math.log(math.tan(math.pi / 4 + math.radians(lat) / 2))

d = json.load(open(os.path.join(HERE, "maroc-regions.geojson"), encoding="utf-8"))
geoms = [(f["properties"]["shapeISO"], shape(f["geometry"])) for f in d["features"]]
minlon = min(g.bounds[0] for _, g in geoms); maxlon = max(g.bounds[2] for _, g in geoms)
minlat = min(g.bounds[1] for _, g in geoms); maxlat = max(g.bounds[3] for _, g in geoms)
x0, y0 = mx(minlon), my(maxlat)
scale = W / (mx(maxlon) - x0)
H = (y0 - my(minlat)) * scale

def pt(lon, lat):
    return ((mx(lon) - x0) * scale, (y0 - my(lat)) * scale)

def ring(coords):
    pts = [pt(x, y) for x, y in coords]
    return "M" + "L".join(f"{x:.1f} {y:.1f}" for x, y in pts) + "Z"

regions = []
for iso, g in geoms:
    g = g.simplify(0.012, preserve_topology=True)  # ~1 km : léger, sans déformer le contour
    polys = list(g.geoms) if g.geom_type == "MultiPolygon" else [g]
    path = "".join(ring(p.exterior.coords) for p in polys if p.area > 0.002)
    bx = [pt(g.bounds[0], g.bounds[3]), pt(g.bounds[2], g.bounds[1])]
    regions.append({"id": iso, "name": NAMES[iso], "d": path, "bbox": [round(bx[0][0], 1), round(bx[0][1], 1), round(bx[1][0], 1), round(bx[1][1], 1)]})

out = {"w": W, "h": round(H, 1), "mx": x0, "my": y0, "scale": scale, "regions": regions,
       "attribution": "Contours : geoBoundaries (CC BY 4.0)"}
os.makedirs(os.path.join(HERE, "..", "src", "data"), exist_ok=True)
json.dump(out, open(os.path.join(HERE, "..", "src", "data", "maroc.json"), "w", encoding="utf-8"), ensure_ascii=False, separators=(",", ":"))
print("régions :", len(regions), "taille :", os.path.getsize(os.path.join(HERE, "..", "src", "data", "maroc.json")) // 1024, "Ko", "viewBox", W, round(H, 1))
