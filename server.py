import csv, io, json, time, threading, urllib.request, zipfile, datetime, os
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from zoneinfo import ZoneInfo
from google.transit import gtfs_realtime_pb2 as pb
os.chdir(os.path.dirname(os.path.abspath(__file__)))
STATIC='https://media.ilevia.fr/opendata/gtfs.zip'
REAL='https://proxy.transport.data.gouv.fr/resource/ilevia-lille-gtfs-rt'
lock=threading.Lock(); state={'lines':[],'trains':[],'status':'Connexion en cours','updated':None}; db={}; loaded=0

def fetch(url):
 with urllib.request.urlopen(urllib.request.Request(url,headers={'User-Agent':'MetroLilleLive/1.0'}),timeout=45) as r: return r.read()
def load():
 global db,loaded
 z=zipfile.ZipFile(io.BytesIO(fetch(STATIC)))
 def rows(name):
  with z.open(name) as f: yield from csv.DictReader(io.TextIOWrapper(f,encoding='utf-8-sig'))
 routes={r['route_id']:r for r in rows('routes.txt') if r.get('route_type') in ('1','400') and r.get('route_short_name','').strip() in ('1','2')}
 if not routes: raise ValueError('Lignes métro 1 et 2 introuvables dans le GTFS')
 trips={r['trip_id']:r for r in rows('trips.txt') if r['route_id'] in routes}
 stops={r['stop_id']:r for r in rows('stops.txt')}
 times={}
 for r in rows('stop_times.txt'):
  if r['trip_id'] in trips: times.setdefault(r['trip_id'],[]).append(r)
 for v in times.values(): v.sort(key=lambda r:int(r['stop_sequence']))
 # choose the longest trip per line, to define a consistent schematic
 lines={}
 for tid,t in trips.items():
  n=routes[t['route_id']]['route_short_name'].strip(); seq=times.get(tid,[])
  if len(seq)>len(lines.get(n,[])): lines[n]=seq
 db={'routes':routes,'trips':trips,'stops':stops,'times':times,'lines':lines}; loaded=time.time()
def sec(s):
 h,m,s=map(int,s.split(':')); return h*3600+m*60+s

def refresh():
 global state
 if not db or time.time()-loaded>21600: load()
 feed=pb.FeedMessage(); feed.ParseFromString(fetch(REAL))
 lines=[]; trains=[]
 for n,seq in sorted(db['lines'].items()):
  lines.append({'n':n,'stations':[{'id':r['stop_id'],'name':db['stops'].get(r['stop_id'],{}).get('stop_name',r['stop_id'])} for r in seq]})
 now=time.time(); paris=ZoneInfo('Europe/Paris'); dt=datetime.datetime.now(paris)
 for e in feed.entity:
  if not e.HasField('trip_update'): continue
  u=e.trip_update; tid=u.trip.trip_id; t=db['trips'].get(tid)
  if not t or u.trip.schedule_relationship==3: continue
  n=db['routes'][t['route_id']]['route_short_name'].strip(); seq=db['times'].get(tid,[]); canonical=db['lines'].get(n,[])
  if not seq or not canonical: continue
  # Only show predictions with absolute timestamps, not inferred theoretical times.
  events=[]
  for s in u.stop_time_update:
   if s.schedule_relationship==1: continue
   a=s.arrival.time if s.HasField('arrival') and s.arrival.HasField('time') else None
   d=s.departure.time if s.HasField('departure') and s.departure.HasField('time') else None
   if a or d: events.append((s.stop_id,a or d,d or a))
  events.sort(key=lambda x:x[1]);
  if not events: continue
  ids=[r['stop_id'] for r in canonical]; pos=None; direction=1
  for i,(sid,a,d) in enumerate(events):
   if sid not in ids: continue
   j=ids.index(sid)
   if a<=now<=d: pos=float(j); break
   if i+1<len(events):
    sid2,a2,d2=events[i+1]
    if sid2 in ids and d<=now<a2 and a2>d:
     k=ids.index(sid2); pos=j+(k-j)*(now-d)/(a2-d); direction=1 if k>j else -1; break
  if pos is None: continue
  if len(events)>1 and events[0][0] in ids and events[-1][0] in ids: direction=1 if ids.index(events[-1][0])>ids.index(events[0][0]) else -1
  trains.append({'n':n,'id':u.vehicle.id if u.HasField('vehicle') and u.vehicle.id else '', 'trip':tid,'pos':pos,'dir':direction,'dest':db['stops'].get(events[-1][0],{}).get('stop_name',''), 'stamp':now})
 with lock: state={'lines':lines,'trains':trains,'status':'Flux reçu — positions estimées','updated':dt.isoformat(),'feed_timestamp':feed.header.timestamp}
def worker():
 global state
 while True:
  try: refresh()
  except Exception as e:
   with lock: state={**state,'status':'Données indisponibles : '+str(e),'trains':[]}
  time.sleep(20)
class Handler(SimpleHTTPRequestHandler):
 def do_GET(self):
  if self.path=='/api':
   with lock: data=json.dumps(state,ensure_ascii=False).encode()
   self.send_response(200); self.send_header('Content-Type','application/json; charset=utf-8'); self.send_header('Cache-Control','no-store'); self.end_headers(); self.wfile.write(data)
  else: super().do_GET()
if __name__=='__main__':
 port=int(os.environ.get('PORT','8080'))
 threading.Thread(target=worker,daemon=True).start(); print(f'Serveur Metro Lille Live sur le port {port}'); ThreadingHTTPServer(('0.0.0.0',port),Handler).serve_forever()
