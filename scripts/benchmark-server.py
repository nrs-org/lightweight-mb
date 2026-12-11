import argparse,sys,concurrent.futures,collections,http.client,json,math,os,platform,random,statistics,subprocess,threading,time,urllib.parse,uuid
from pathlib import Path

parser=argparse.ArgumentParser(description='Compare local Docker MusicBrainz :5000 with a temporary lightweight MB :5019 server using Linux cgroup v2 metrics.')
parser.add_argument('--db', type=Path, required=True, help='Complete lightweight catalogue to serve read-only')
parser.add_argument('--repo', type=Path, default=Path(__file__).resolve().parent.parent)
parser.add_argument('--corpus', type=Path, default=Path(__file__).with_name('benchmark-corpus.json'))
parser.add_argument('--output', type=Path, default=Path('server-benchmark.json'))
parser.add_argument('--sustained', action='store_true', help='Warm each server, then run eight concurrent clients for 30 seconds per server')
parser.add_argument('--docker-sequence', type=int, help='Source sequence for report metadata, if known')
parser.add_argument('--connections', type=int, default=8, help='Lightweight read pool size (1 to 64)')
parser.add_argument('--servers', choices=['docker','lightweight'], nargs='+', default=['docker','lightweight'])
args=parser.parse_args()
if not 1<=args.connections<=64:parser.error("--connections must be 1 to 64")
repo=args.repo.resolve()
database=args.db.resolve()
corpus=json.loads(args.corpus.read_text())
sustained=args.sustained
output=args.output.resolve()
unit='lightweight-mb-bench-'+uuid.uuid4().hex[:10]+'.service'
report={'started_at':time.strftime('%Y-%m-%dT%H:%M:%S%z'),'database':str(database),'requests':corpus,'results':[],'notes':['Same app-style requests with fmt=json and identical includes; HTTP keep-alive and identity encoding.','CPU is cgroup usage_usec, excluding the benchmark client. Memory working set = memory.current - inactive_file; swap is reported separately.','Existing caches retained; no host cache flush, swap manipulation, or original service restart. First pass is not a controlled cold-cache benchmark.','Docker catalogue sequence supplied by operator: '+str(args.docker_sequence)+'. Lightweight sequence is recorded in lightweight_health.','Compare database placement and catalogue dates before interpreting results.','Read/API serving only; no lightweight replication or compaction during benchmark.']}
report['connections']=args.connections
report['host']={'logical_cpus':os.cpu_count(),'memory_total_kib':int(Path('/proc/meminfo').read_text().splitlines()[0].split()[1]),'cpu_model':next((line.split(':',1)[1].strip() for line in Path('/proc/cpuinfo').read_text().splitlines() if line.startswith('model name')),'unknown')}
def save():
 p=output.with_suffix('.tmp');p.write_text(json.dumps(report,indent=2,ensure_ascii=False)+'\n');os.replace(p,output)
def log(s):print(time.strftime('%H:%M:%S'),s,flush=True)
def command(args):return subprocess.check_output(args,text=True)
rows=json.loads(command(['docker','inspect',*['musicbrainz-docker-'+n+'-1' for n in ['musicbrainz','db','valkey','search','indexer']]])) if 'docker' in args.servers else []
groups={}
for r in rows:
 group=Path('/proc/'+str(r['State']['Pid'])+'/cgroup').read_text().strip().split('0::')[-1]
 assert r['Id'] in group,'container cgroup mismatch'
 groups[r['Name'].strip('/')]=Path('/sys/fs/cgroup')/group.lstrip('/')

def metric(path):
 cpu=dict(line.split() for line in (path/'cpu.stat').read_text().splitlines());mem=dict(line.split() for line in (path/'memory.stat').read_text().splitlines())
 current=int((path/'memory.current').read_text())
 return {'cpu_seconds':int(cpu['usage_usec'])/1e6,'memory_bytes':current,'working_set_bytes':max(0,current-int(mem.get('inactive_file',0))),'swap_bytes':int((path/'memory.swap.current').read_text()),'anonymous_bytes':int(mem.get('anon',0)),'shmem_bytes':int(mem.get('shmem',0))}
def snapshot(paths):return {name:metric(path) for name,path in paths.items()}
def aggregate(sample):return {key:sum(v[key] for v in sample.values()) for key in next(iter(sample.values()))}
def quantiles(values):
 values=sorted(values)
 if not values:return None
 def q(p):return values[max(0,math.ceil(len(values)*p)-1)]
 return {'mean':statistics.mean(values),'median':statistics.median(values),'p95':q(.95),'p99':q(.99),'max':values[-1]}
local=threading.local()
def fetch(server,item):
 if not hasattr(local,'connections'):local.connections={}
 conn=local.connections.get(server)
 if conn is None:conn=http.client.HTTPConnection('127.0.0.1',5000 if server=='docker' else 5019,timeout=45);local.connections[server]=conn
 target='/ws/2/'+item['path']+'?'+urllib.parse.urlencode(item['query'])
 began=time.perf_counter();status=None;error=None;size=0
 try:
  conn.request('GET',target,headers={'User-Agent':'musiclib-rs/0.1.0 ( https://github.com/nrs-org/musiclib-rs )','Accept-Encoding':'identity'})
  response=conn.getresponse();status=response.status;body=response.read();size=len(body)
  if status==200:json.loads(body)
  else:error='HTTP '+str(status)
 except Exception as e:
  error=type(e).__name__;conn.close();local.connections.pop(server,None)
 return {'kind':item['kind'],'path':item['path'],'label':item['label'],'milliseconds':(time.perf_counter()-began)*1000,'status':status,'error':error,'response_bytes':size}

started_unit=False
try:
 subprocess.run(['systemd-run','--user','--unit='+unit,'--collect','-p','MemoryAccounting=yes','-p','CPUAccounting=yes','--working-directory='+str(repo),str(repo/'bin/lightweight-mb'),'serve','--db',str(database),'--listen','127.0.0.1:5019','--connections',str(args.connections)],check=True,text=True,capture_output=True)
 started_unit=True
 deadline=time.monotonic()+20
 while True:
  try:
   conn=http.client.HTTPConnection('127.0.0.1',5019,timeout=2);conn.request('GET','/healthz');response=conn.getresponse();health=json.loads(response.read());conn.close();assert response.status==200;break
  except Exception:
   if time.monotonic()>deadline:raise
   time.sleep(.1)
 props=dict(line.split('=',1) for line in command(['systemctl','--user','show',unit,'-p','ControlGroup','-p','MainPID']).splitlines())
 lmb_group=Path('/sys/fs/cgroup')/props['ControlGroup'].lstrip('/')
 groups['lightweight-mb']=lmb_group
 report['lightweight_health']=health;report['groups']={name:str(path) for name,path in groups.items()}
 paths_by_server={'docker':{name:path for name,path in groups.items() if name!='lightweight-mb'},'lightweight':{'lightweight-mb':lmb_group}}
 log('Measuring idle CPU/RAM/swap for 10 seconds.');before=snapshot(groups);time.sleep(10);after=snapshot(groups)
 idle={name:{'cpu_cores':(after[name]['cpu_seconds']-before[name]['cpu_seconds'])/10,**{k:v for k,v in after[name].items() if k!='cpu_seconds'}} for name in groups}
 report['idle']=idle;save()
 phases=[('warmup',1,1),('sustained-concurrency8',8,1)] if sustained else [('first-pass',1,1),('warm-serial',1,2),('warm-concurrency4',4,2),('warm-concurrency8',8,2)]
 for phase,concurrency,repeats in phases:
  for server in args.servers:
   paths=paths_by_server[server];items=corpus*repeats;random.Random(73+concurrency).shuffle(items)
   log(server+' '+phase+': '+str(len(items))+' requests at concurrency '+str(concurrency))
   initial=snapshot(paths);samples=[];stop=threading.Event()
   def monitor():
    while not stop.wait(.2):
     try:samples.append(snapshot(paths))
     except OSError:pass
   thread=threading.Thread(target=monitor,daemon=True);thread.start()
   results=[];began=time.perf_counter()
   try:
    with concurrent.futures.ThreadPoolExecutor(max_workers=concurrency) as executor:
     if phase=='sustained-concurrency8':
      deadline=began+30
      def worker(worker_id):
       collected=[];index=worker_id
       while time.perf_counter()<deadline:
        collected.append(fetch(server,items[index%len(items)]));index+=concurrency
       return collected
      futures=[executor.submit(worker,i) for i in range(concurrency)]
      for future in concurrent.futures.as_completed(futures):results.extend(future.result())
     else:
      futures=[executor.submit(fetch,server,item) for item in items]
      for future in concurrent.futures.as_completed(futures):
       results.append(future.result())
       if len(results)%40==0:log(server+' '+phase+': '+str(len(results))+'/'+str(len(items)))
   finally:stop.set();thread.join()
   elapsed=time.perf_counter()-began;final=snapshot(paths);samples=[initial,*samples,final]
   cpu=sum(final[name]['cpu_seconds']-initial[name]['cpu_seconds'] for name in paths)
   baseline=sum(idle[name]['cpu_cores'] for name in paths)*elapsed
   total_memory=[aggregate(x) for x in samples]
   successful=[r for r in results if r['status']==200 and r['error'] is None]
   by_kind={kind:quantiles([x['milliseconds'] for x in successful if x['kind']==kind]) for kind in sorted({r['kind'] for r in results})}
   result={'server':server,'phase':phase,'concurrency':concurrency,'requests':len(results),'successes':len(successful),'statuses':dict(collections.Counter(str(x['status']) for x in results)),'errors':[x for x in results if x['error']],'seconds':elapsed,'requests_per_second':len(results)/elapsed,'latency_ms':quantiles([x['milliseconds'] for x in successful]),'cpu_seconds':cpu,'cpu_ms_per_request':cpu*1000/len(results),'idle_adjusted_cpu_ms_per_request':max(0,cpu-baseline)*1000/len(results),'average_cpu_cores':cpu/elapsed,'peak_working_set_bytes':max(x['working_set_bytes'] for x in total_memory),'peak_memory_bytes':max(x['memory_bytes'] for x in total_memory),'peak_swap_bytes':max(x['swap_bytes'] for x in total_memory),'peak_working_set_plus_swap_bytes':max(x['working_set_bytes']+x['swap_bytes'] for x in total_memory),'memory_before':initial,'memory_after':final,'latency_by_kind_ms':by_kind,'samples':results}
   report['results'].append(result);save()
   log(json.dumps({key:result[key] for key in ['server','phase','successes','requests','seconds','latency_ms','cpu_ms_per_request','peak_working_set_bytes','peak_swap_bytes']}))
   if len(successful)<len(results)*.9:raise RuntimeError('More than 10% of requests failed; stopping further load.')
 report['finished_at']=time.strftime('%Y-%m-%dT%H:%M:%S%z');report['status']='complete';save()
finally:
 if started_unit:subprocess.run(['systemctl','--user','stop',unit],check=False,capture_output=True)
 log('Owned temporary lightweight benchmark service stopped.')
