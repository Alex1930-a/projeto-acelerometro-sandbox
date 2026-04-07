import json, urllib.request, statistics

url = 'http://127.0.0.1:8001/api/readings/route?mac=all&start=2026-03-01T00:00:00&end=2026-04-03T23:59:59&limit=50000'
resp = urllib.request.urlopen(url, timeout=120)
data = json.loads(resp.read())
print("Total readings:", len(data))

# Filter to area shown in screenshot (IGARÁ grid area)
# Approx: lat -29.895 to -29.905, lon -51.145 to -51.160
area = []
for r in data:
    lat = r.get("lat")
    lon = r.get("lon")
    if lat is None or lon is None:
        continue
    lat = float(lat)
    lon = float(lon)
    if -29.906 <= lat <= -29.894 and -51.162 <= lon <= -51.145:
        area.append(r)

print("Points in IGARÁ area:", len(area))

if not area:
    print("No points in area, showing all unique coords...")
    seen = set()
    for r in data:
        lat = r.get("lat")
        lon = r.get("lon")
        if lat is None or lon is None:
            continue
        key = (round(float(lat), 4), round(float(lon), 4))
        if key not in seen:
            seen.add(key)
            y = r.get("accel_y", "?")
            m = r.get("modulo", "?")
            x = r.get("accel_x", "?")
            z = r.get("accel_z", "?")
            print("  lat=%.6f lon=%.6f Y=%s mod=%s X=%s Z=%s" % (
                float(r["lat"]), float(r["lon"]), y, m, x, z))
    import sys
    sys.exit()

# Analyze each unique point in the area
print("\n=== CADA PONTO NA AREA (unico por coord) ===")
seen = set()
bom = 0
irr = 0
ruim = 0
for r in area:
    lat = float(r["lat"])
    lon = float(r["lon"])
    key = (round(lat, 5), round(lon, 5))
    if key in seen:
        continue
    seen.add(key)
    
    y = float(r.get("accel_y", 0)) if r.get("accel_y") is not None else None
    m = float(r.get("modulo", 0)) if r.get("modulo") is not None else None
    x = float(r.get("accel_x", 0)) if r.get("accel_x") is not None else None
    z = float(r.get("accel_z", 0)) if r.get("accel_z") is not None else None
    
    # Classify as the JS does
    tipo_y = "Indef"
    if y is not None:
        abs_y = abs(y)
        if abs_y > 0.350:
            tipo_y = "Ruim"
        elif abs_y > 0.250:
            tipo_y = "Irregular"
        else:
            tipo_y = "Bom"
    
    tipo_m = "Indef"
    if m is not None:
        if m < 0.50:
            tipo_m = "Bom(sensor)"
        else:
            dev = abs(m - 1.0)
            if dev >= 0.50:
                tipo_m = "Ruim"
            elif dev >= 0.30:
                tipo_m = "Irregular"
            else:
                tipo_m = "Bom"
    
    # Final = worst
    rank = {"Ruim": 3, "Irregular": 2, "Bom": 1, "Bom(sensor)": 1, "Indef": 0}
    final = tipo_y if rank.get(tipo_y, 0) >= rank.get(tipo_m, 0) else tipo_m
    
    if final == "Bom" or final == "Bom(sensor)":
        bom += 1
    elif final == "Irregular":
        irr += 1
    else:
        ruim += 1
    
    dev_str = "%.4f" % abs(m - 1.0) if m else "?"
    print("  %.6f, %.6f | Y=%s |Y|=%.4f tipoY=%s | mod=%s dev=%s tipoM=%s | FINAL=%s" % (
        lat, lon,
        ("%+.4f" % y) if y is not None else "?",
        abs(y) if y is not None else 0,
        tipo_y,
        ("%.4f" % m) if m is not None else "?",
        dev_str,
        tipo_m,
        final
    ))

print("\nResumo: Bom=%d Irregular=%d Ruim=%d" % (bom, irr, ruim))

# Also check: what are the module values causing Ruim?
print("\n=== PONTOS RUIM - detalhes ===")
for r in area:
    lat = float(r["lat"])
    lon = float(r["lon"])
    y = float(r.get("accel_y", 0)) if r.get("accel_y") is not None else None
    m = float(r.get("modulo", 0)) if r.get("modulo") is not None else None
    
    is_ruim = False
    if y is not None and abs(y) > 0.350:
        is_ruim = True
    if m is not None and m >= 0.50 and abs(m - 1.0) >= 0.50:
        is_ruim = True
    
    if is_ruim:
        key = (round(lat, 5), round(lon, 5))
        print("  %.6f, %.6f | Y=%s mod=%s X=%s Z=%s ts=%s" % (
            lat, lon,
            r.get("accel_y", "?"), r.get("modulo", "?"),
            r.get("accel_x", "?"), r.get("accel_z", "?"),
            r.get("timestamp", "?")))

# Check the Rua dos Sabiás / Açucena area specifically (right side of screenshot)
print("\n=== RUA ACUCENA / SABIÁS (lon > -51.150) ===")
acucena = [r for r in area if float(r["lon"]) > -51.150]
print("Points:", len(acucena))
for r in acucena:
    lat = float(r["lat"])
    lon = float(r["lon"])
    y = r.get("accel_y", "?")
    m = r.get("modulo", "?")
    print("  %.6f, %.6f | Y=%s mod=%s" % (lat, lon, y, m))
