import csv, io, json, time, threading, urllib.request, zipfile, datetime, os, re
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from zoneinfo import ZoneInfo
from google.transit import gtfs_realtime_pb2 as pb

os.chdir(os.path.dirname(os.path.abspath(__file__)))
STATIC = 'https://media.ilevia.fr/opendata/gtfs.zip'
REAL = 'https://proxy.transport.data.gouv.fr/resource/ilevia-lille-gtfs-rt'
lock = threading.Lock()
state = {'lines': [], 'trains': [], 'status': 'Connexion en cours', 'updated': None}
db = {}
loaded = 0


def fetch(url):
    req = urllib.request.Request(url, headers={'User-Agent': 'MetroLilleLive/1.1'})
    with urllib.request.urlopen(req, timeout=45) as response:
        return response.read()


def normalize_line(route):
    short = (route.get('route_short_name') or '').strip().upper()
    compact = re.sub(r'[^A-Z0-9]', '', short)
    if compact in ('1', 'M1', 'METRO1', 'L1', 'LINE1', 'LIGNE1'):
        return '1'
    if compact in ('2', 'M2', 'METRO2', 'L2', 'LINE2', 'LIGNE2'):
        return '2'
    # Some GTFS exports put the line number in the long name instead.
    long_name = ' '.join((route.get(k) or '') for k in ('route_long_name', 'route_desc')).lower()
    if re.search(r'\b(m[ée]tro|ligne)\s*1\b', long_name):
        return '1'
    if re.search(r'\b(m[ée]tro|ligne)\s*2\b', long_name):
        return '2'
    return None


def load():
    global db, loaded
    archive = zipfile.ZipFile(io.BytesIO(fetch(STATIC)))

    def rows(filename):
        with archive.open(filename) as file:
            yield from csv.DictReader(io.TextIOWrapper(file, encoding='utf-8-sig'))

    all_routes = list(rows('routes.txt'))
    routes = {}
    route_lines = {}
    for route in all_routes:
        line = normalize_line(route)
        if line is None:
            continue
        try:
            route_type = int(route.get('route_type') or -1)
        except ValueError:
            route_type = -1
        # GTFS uses 1 for subway in the basic model and 400-499
        # for extended subway/rail classifications used by some publishers.
        long_name = ' '.join((route.get(k) or '') for k in ('route_long_name', 'route_desc')).lower()
        subway_type = route_type == 1 or 400 <= route_type < 500
        subway_label = bool(re.search(r'm[ée]tro|subway', long_name))
        if subway_type or subway_label:
            routes[route['route_id']] = route
            route_lines[route['route_id']] = line

    if not routes:
        examples = '; '.join(
            f"{r.get('route_short_name','')} (type {r.get('route_type','?')}, {r.get('route_long_name','')})"
            for r in all_routes if normalize_line(r)
        )
        raise ValueError('Lignes métro 1/2 non reconnues dans le GTFS. Exemples trouvés : ' + (examples[:500] or 'aucune ligne 1 ou 2'))

    trips = {r['trip_id']: r for r in rows('trips.txt') if r.get('route_id') in routes}
    stops = {r['stop_id']: r for r in rows('stops.txt')}
    times = {}
    for row in rows('stop_times.txt'):
        if row.get('trip_id') in trips:
            times.setdefault(row['trip_id'], []).append(row)
    for values in times.values():
        values.sort(key=lambda row: int(row.get('stop_sequence') or 0))

    canonical = {}
    for trip_id, trip in trips.items():
        line = route_lines[trip['route_id']]
        sequence = times.get(trip_id, [])
        if len(sequence) > len(canonical.get(line, [])):
            canonical[line] = sequence

    lines = {}
    for line, sequence in canonical.items():
        seen = set()
        stations = []
        for row in sequence:
            stop_id = row['stop_id']
            stop = stops.get(stop_id, {})
            # Keep platform-specific stops when the feed provides them; remove exact duplicates.
            key = stop_id
            if key not in seen:
                seen.add(key)
                stations.append({'id': stop_id, 'name': stop.get('stop_name', stop_id)})
        lines[line] = stations

    db = {'routes': routes, 'route_lines': route_lines, 'trips': trips,
          'stops': stops, 'times': times, 'lines': lines}
    loaded = time.time()


def refresh():
    global state
    if not db or time.time() - loaded > 21600:
        load()

    # Publish the static metro map immediately, even if the realtime feed is down.
    public_lines = [{'n': line, 'stations': stations} for line, stations in sorted(db['lines'].items())]
    with lock:
        state = {'lines': public_lines, 'trains': [],
                 'status': 'Plan métro chargé — attente des données temps réel',
                 'updated': datetime.datetime.now(ZoneInfo('Europe/Paris')).isoformat()}

    feed = pb.FeedMessage()
    feed.ParseFromString(fetch(REAL))
    trains = []
    now = time.time()
    paris = ZoneInfo('Europe/Paris')
    dt = datetime.datetime.now(paris)

    for entity in feed.entity:
        if not entity.HasField('trip_update'):
            continue
        update = entity.trip_update
        trip_id = update.trip.trip_id
        trip = db['trips'].get(trip_id)
        if not trip or update.trip.schedule_relationship == 3:
            continue
        line = db['route_lines'][trip['route_id']]
        sequence = db['times'].get(trip_id, [])
        canonical = db['lines'].get(line, [])
        if not sequence or not canonical:
            continue
        events = []
        for stop_update in update.stop_time_update:
            if stop_update.schedule_relationship == 1:
                continue
            arrival = stop_update.arrival.time if stop_update.HasField('arrival') and stop_update.arrival.HasField('time') else None
            departure = stop_update.departure.time if stop_update.HasField('departure') and stop_update.departure.HasField('time') else None
            if arrival or departure:
                events.append((stop_update.stop_id, arrival or departure, departure or arrival))
        events.sort(key=lambda event: event[1])
        if not events:
            continue

        station_ids = [station['id'] for station in canonical]
        position = None
        direction = 1
        for index, (stop_id, arrival, departure) in enumerate(events):
            if stop_id not in station_ids:
                continue
            current_index = station_ids.index(stop_id)
            if arrival <= now <= departure:
                position = float(current_index)
                break
            if index + 1 < len(events):
                next_id, next_arrival, _ = events[index + 1]
                if next_id in station_ids and departure <= now < next_arrival and next_arrival > departure:
                    next_index = station_ids.index(next_id)
                    position = current_index + (next_index - current_index) * ((now - departure) / (next_arrival - departure))
                    direction = 1 if next_index > current_index else -1
                    break
        if position is None:
            continue
        if len(events) > 1 and events[0][0] in station_ids and events[-1][0] in station_ids:
            direction = 1 if station_ids.index(events[-1][0]) > station_ids.index(events[0][0]) else -1
        vehicle_id = update.vehicle.id if update.HasField('vehicle') and update.vehicle.id else ''
        destination = db['stops'].get(events[-1][0], {}).get('stop_name', '')
        trains.append({'n': line, 'id': vehicle_id, 'trip': trip_id,
                       'pos': position, 'dir': direction, 'dest': destination, 'stamp': now})

    public_lines = [{'n': line, 'stations': stations} for line, stations in sorted(db['lines'].items())]
    with lock:
        state = {'lines': public_lines, 'trains': trains,
                 'status': 'Horaires temps réel reçus — positions estimées',
                 'updated': dt.isoformat(), 'feed_timestamp': feed.header.timestamp}


def worker():
    global state
    while True:
        try:
            refresh()
        except Exception as error:
            with lock:
                # Preserve the static route map if the real-time feed is temporarily unavailable.
                old_lines = state.get('lines', [])
                state = {**state, 'lines': old_lines, 'status': 'Données temps réel indisponibles : ' + str(error), 'trains': []}
        time.sleep(20)


class Handler(SimpleHTTPRequestHandler):
    def do_GET(self):
        if self.path == '/api':
            with lock:
                payload = json.dumps(state, ensure_ascii=False).encode('utf-8')
            self.send_response(200)
            self.send_header('Content-Type', 'application/json; charset=utf-8')
            self.send_header('Cache-Control', 'no-store')
            self.end_headers()
            self.wfile.write(payload)
        else:
            super().do_GET()


if __name__ == '__main__':
    port = int(os.environ.get('PORT', '8080'))
    threading.Thread(target=worker, daemon=True).start()
    print(f'Serveur Metro Lille Live sur le port {port}')
    ThreadingHTTPServer(('0.0.0.0', port), Handler).serve_forever()
