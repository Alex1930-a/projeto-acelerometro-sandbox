import json, urllib.request

url = 'http://127.0.0.1:8001/api/readings/route?mac=all&start=2026-03-01T00:00:00&end=2026-04-03T23:59:59&limit=50000'
resp = urllib.request.urlopen(url, timeout=120)
data = json.loads(resp.read())

# IGARÁ grid area: lat -29.896 to -29.903, lon -51.160 to -51.148
area = []
for r in data:
    lat = r.get("lat")
    lon = r.get("lon")
    if lat is None or lon is None:
        continue
    lat = float(lat)
    lon = float(lon)
    if -29.904 <= lat <= -29.896 and -51.161 <= lon <= -51.147:
        area.append((lat, lon))

# Get unique coordinates rounded to 4 decimals
seen = set()
unique = []
for lat, lon in area:
    key = (round(lat, 4), round(lon, 4))
    if key not in seen:
        seen.add(key)
        unique.append((lat, lon))

# Sort by longitude to identify N-S streets, then by latitude for E-W streets
unique.sort(key=lambda p: (round(p[1], 3), p[0]))

print("=== Unique coords in IGARÁ area (%d) ===" % len(unique))
for lat, lon in unique:
    print("  %.6f, %.6f" % (lat, lon))

# Identify clusters by longitude (N-S streets)
print("\n=== N-S street clusters (by longitude) ===")
lon_clusters = {}
for lat, lon in unique:
    lon_key = round(lon, 3)
    if lon_key not in lon_clusters:
        lon_clusters[lon_key] = []
    lon_clusters[lon_key].append((lat, lon))

for lon_key in sorted(lon_clusters.keys()):
    pts = lon_clusters[lon_key]
    lats = [p[0] for p in pts]
    print("  lon ~%.3f: %d points, lat range %.6f to %.6f" % (lon_key, len(pts), min(lats), max(lats)))
    for lat, lon in sorted(pts):
        print("    %.6f, %.6f" % (lat, lon))

# Identify clusters by latitude (E-W streets)
print("\n=== E-W street clusters (by latitude) ===")
lat_clusters = {}
for lat, lon in unique:
    lat_key = round(lat, 3)
    if lat_key not in lat_clusters:
        lat_clusters[lat_key] = []
    lat_clusters[lat_key].append((lat, lon))

for lat_key in sorted(lat_clusters.keys()):
    pts = lat_clusters[lat_key]
    lons = [p[1] for p in pts]
    print("  lat ~%.3f: %d points, lon range %.6f to %.6f" % (lat_key, len(pts), min(lons), max(lons)))
