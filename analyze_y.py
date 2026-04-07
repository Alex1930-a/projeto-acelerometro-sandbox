import sys, json, statistics, urllib.request

# Wider range to catch actual driving data
url = 'http://127.0.0.1:8001/api/readings/route?mac=all&start=2026-03-01T00:00:00&end=2026-04-03T23:59:59&limit=50000'
resp = urllib.request.urlopen(url, timeout=120)
data = json.loads(resp.read())

print("Total readings:", len(data))

# Filter to only actual movement: require lat/lon to change by at least 0.0001 degrees
moving = []
prev = None
for r in data:
    lat = r.get("lat")
    lon = r.get("lon")
    y = r.get("accel_y")
    if lat is None or lon is None or y is None:
        continue
    lat = float(lat)
    lon = float(lon)
    if prev is not None:
        if abs(lat - prev[0]) > 0.0001 or abs(lon - prev[1]) > 0.0001:
            moving.append(r)
    prev = (lat, lon)

print("Moving points (GPS shifted):", len(moving))

if len(moving) < 10:
    # Fallback: just use all unique coords
    seen_coords = set()
    moving = []
    for r in data:
        lat = r.get("lat")
        lon = r.get("lon")
        y = r.get("accel_y")
        if lat is None or lon is None or y is None:
            continue
        key = (round(float(lat),4), round(float(lon),4))
        if key not in seen_coords:
            seen_coords.add(key)
            moving.append(r)
    print("Unique coords:", len(moving))

if not moving:
    print("No usable data")
    sys.exit()

ys = [float(r["accel_y"]) for r in moving]
abs_ys = [abs(y) for y in ys]
mods = [float(r.get("modulo",0)) for r in moving]

print("Min Y:", round(min(ys),4), " Max Y:", round(max(ys),4))
print("Min |Y|:", round(min(abs_ys),4), " Max |Y|:", round(max(abs_ys),4))
print("Mean |Y|:", round(statistics.mean(abs_ys),4))
print("Median |Y|:", round(statistics.median(abs_ys),4))

srt = sorted(abs_ys)
print("\nPercentis |Y|:")
for p in [10,25,50,75,80,85,90,95,99]:
    idx = min(int(len(srt)*p/100), len(srt)-1)
    print("  P%d: %.4f" % (p, srt[idx]))

print("\nDistrib |Y|:")
ranges = [(0,0.05),(0.05,0.08),(0.08,0.10),(0.10,0.12),(0.12,0.15),(0.15,0.20),(0.20,0.25),(0.25,0.30),(0.30,0.50),(0.50,1.0),(1.0,99)]
for lo,hi in ranges:
    c = sum(1 for y in abs_ys if lo <= y < hi)
    pct = c/len(abs_ys)*100
    label = "%.2f-%.2f" % (lo,hi) if hi<99 else "1.0+"
    print("  %s: %d (%.1f%%)" % (label, c, pct))

print("\nDistrib Modulo (desvio de 1.0):")
devs = [abs(m - 1.0) for m in mods]
dev_ranges = [(0,0.02),(0.02,0.04),(0.04,0.06),(0.06,0.10),(0.10,0.15),(0.15,0.25),(0.25,0.50),(0.50,1.0),(1.0,99)]
for lo,hi in dev_ranges:
    c = sum(1 for d in devs if lo <= d < hi)
    pct = c/len(devs)*100
    label = "%.2f-%.2f" % (lo,hi) if hi<99 else "1.0+"
    print("  %s: %d (%.1f%%)" % (label, c, pct))

# All unique locations sorted
print("\n=== Todas as coordenadas unicas (lat, lon, Y, mod) ===")
seen = set()
for r in sorted(data, key=lambda x: (float(x.get("lat",0)), float(x.get("lon",0)))):
    lat = r.get("lat")
    lon = r.get("lon")
    y = r.get("accel_y")
    m = r.get("modulo",0)
    if lat is None or lon is None or y is None:
        continue
    key = (round(float(lat),3), round(float(lon),3))
    if key not in seen:
        seen.add(key)
        print("  %.6f, %.6f, Y=%+.4f, mod=%.4f" % (float(lat), float(lon), float(y), float(m)))

# Show all devices
print("\n=== Devices ===")
devices = {}
for r in data:
    mac = r.get("mac", "?")
    if mac not in devices:
        devices[mac] = 0
    devices[mac] += 1
for mac, cnt in devices.items():
    print("  %s: %d readings" % (mac, cnt))
