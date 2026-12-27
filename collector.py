#!/usr/bin/env python3
"""Public metadata only. No inference, auth, or LLM calls."""
import argparse, concurrent.futures as futures, datetime as dt, hashlib, json, os, sqlite3, time, urllib.request, urllib.error, xml.etree.ElementTree as ET
from decimal import Decimal, InvalidOperation
from pathlib import Path

MAX_BYTES = 12 * 1024 * 1024
SCHEMA = """
CREATE TABLE IF NOT EXISTS runs(id INTEGER PRIMARY KEY, started TEXT, finished TEXT);
CREATE TABLE IF NOT EXISTS sources(id TEXT PRIMARY KEY, config TEXT NOT NULL, last_count INTEGER, last_success TEXT, etag TEXT, modified TEXT, last_hash TEXT, baseline INTEGER DEFAULT 0);
CREATE TABLE IF NOT EXISTS coverage(run INTEGER, source TEXT, url TEXT, at TEXT, http INTEGER, status TEXT, count INTEGER, sha256 TEXT, elapsed_ms INTEGER, headers TEXT, error TEXT, PRIMARY KEY(run,source));
CREATE TABLE IF NOT EXISTS entries(source TEXT, raw_id TEXT, record TEXT, first_seen TEXT, last_seen TEXT, missing INTEGER DEFAULT 0, active INTEGER DEFAULT 1, PRIMARY KEY(source,raw_id));
CREATE TABLE IF NOT EXISTS events(id INTEGER PRIMARY KEY, run INTEGER, source TEXT, raw_id TEXT, kind TEXT, at TEXT, record TEXT, before TEXT, after TEXT);
"""
def utc(): return dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")
def canonical(x): return json.dumps(x, ensure_ascii=False, sort_keys=True, separators=(",",":"))
def digest(b): return hashlib.sha256(b).hexdigest()
def date(v):
    if v is None: return None
    if isinstance(v,(int,float)) and not isinstance(v,bool): return dt.datetime.fromtimestamp(v,dt.timezone.utc).isoformat()
    if isinstance(v,str):
        try: return dt.datetime.fromisoformat(v.replace("Z","+00:00")).isoformat()
        except ValueError: return None
    return None
def pricing(p):
    if p is None:return None
    if not isinstance(p,dict): raise ValueError("pricing schema changed")
    result={}
    for k,v in p.items():
        # Scalar prices only; structured tiers preserved separately if present.
        if isinstance(v,(str,int,float)) and not isinstance(v,bool):
            try:
                d=Decimal(str(v))
                if not d.is_finite(): raise ValueError("nonfinite price")
                result[k]=format(d.normalize(),"f")
            except InvalidOperation: result[k]=v
        else: result[k]=v
    return result
def parse(cfg, body):
    kind=cfg["kind"]; out={}
    def add(raw,rec):
        if not isinstance(raw,str) or not raw.strip() or raw in out: raise ValueError("empty/duplicate ID")
        out[raw]=rec
    if kind in ("catalog","hf"):
        data=json.loads(body)
        data=data if kind=="hf" else data["data"]
        if not isinstance(data,list):raise ValueError("expected list")
        for x in data:
            raw=x["id"]
            if not isinstance(raw,str):raise ValueError("bad ID")
            if kind=="hf":
                rec={"title":raw,"milestone":"repository_seen","event_time":date(x.get("createdAt")),"event_time_type":"repository_created","url":"https://huggingface.co/"+raw,"pipeline":x.get("pipeline_tag"),"tags":sorted(x.get("tags") or []),"gated":x.get("gated"),"private":x.get("private")}
            else:
                rec={"title":x.get("name") or raw,"milestone":"catalog_listing_seen","event_time":date(x.get("created")),"event_time_type":"catalog_created","vendor_release_time":date(x.get("released")),"url":cfg["url"],"pricing":pricing(x.get("pricing")),"pricing_unit":"provider_raw; verify units before comparison","canonical_slug":x.get("canonical_slug"),"context":x.get("context_length",x.get("context_window")),"open_weight_claim":x.get("is_open_weight"),"modalities":x.get("modalities") or {k:x.get("architecture",{}).get(k) for k in ("input_modalities","output_modalities")},"type":x.get("type")}
            add(raw,rec)
    elif kind=="atom":
        if b"<!DOCTYPE" in body.upper() or b"<!ENTITY" in body.upper():raise ValueError("DTD/ENTITY refused")
        root=ET.fromstring(body); ns={"a":"http://www.w3.org/2005/Atom"}
        if root.tag!="{http://www.w3.org/2005/Atom}feed":raise ValueError("expected Atom")
        for e in root.findall("a:entry",ns):
            raw=e.findtext("a:id",namespaces=ns); link=e.find("a:link[@rel='alternate']",ns)
            if link is None:raise ValueError("missing alternate link")
            published=e.findtext("a:published",namespaces=ns)
            rec={"title":e.findtext("a:title",namespaces=ns),"milestone":"repository_release_entry","event_time":date(published or e.findtext("a:updated",namespaces=ns)),"event_time_type":"published" if published else "entry_updated_not_release_date","url":link.attrib["href"],"content_hash":digest((e.findtext("a:content",default="",namespaces=ns)).encode())}
            add(raw,rec)
    else:raise ValueError("unknown source type")
    if len(out)<cfg["min_count"]:raise ValueError("empty or truncated response")
    return out
def fetch(cfg, previous):
    h={"User-Agent":"AI-Radar-Collector/0.1 (public metadata; no inference)","Accept":"application/json, application/atom+xml"}
    if previous:
        if previous["etag"]:h["If-None-Match"]=previous["etag"]
        if previous["modified"]:h["If-Modified-Since"]=previous["modified"]
    start=time.monotonic(); code=None; body=None; headers={}; error=None
    try:
        req=urllib.request.Request(cfg["url"],headers=h,method="GET")
        with urllib.request.urlopen(req,timeout=18) as r:
            code=r.status; headers=dict(r.headers.items()); body=r.read(MAX_BYTES+1)
            if len(body)>MAX_BYTES:raise ValueError("response size limit")
    except urllib.error.HTTPError as e:
        code=e.code; headers=dict(e.headers.items()); body=e.read(MAX_BYTES+1) if e.code!=304 else None
        if code!=304:error=f"HTTP {code}"
    except Exception as e:error=str(e)
    return {"http":code,"headers":headers,"body":body,"error":error,"elapsed_ms":round(1000*(time.monotonic()-start))}
def header(h,k):return next((v for key,v in h.items() if key.lower()==k.lower()),None)
def connect(p):
    p.parent.mkdir(parents=True,exist_ok=True); db=sqlite3.connect(p,timeout=5); db.row_factory=sqlite3.Row;db.executescript(SCHEMA);return db
def process(db,configs,fetcher=fetch):
    # Single writer lock, including fetch, prevents overlapping runs and leaves complete transaction on crash.
    db.execute("BEGIN IMMEDIATE")
    started=utc(); run=db.execute("INSERT INTO runs(started) VALUES(?)",(started,)).lastrowid
    try:
        prev={}
        for c in configs:
            p=db.execute("SELECT * FROM sources WHERE id=?",(c["id"],)).fetchone()
            if p and p["config"]!=canonical(c):raise ValueError("config changed: use a new source ID")
            prev[c["id"]]=p
        with futures.ThreadPoolExecutor(max_workers=5) as pool:
            pending=[]
            for c in configs:
                last=db.execute("SELECT * FROM coverage WHERE source=? ORDER BY run DESC LIMIT 1",(c["id"],)).fetchone()
                delay=None
                if last and last["http"]==429:
                    retry=header(json.loads(last["headers"]),"Retry-After")
                    try:
                        deadline=dt.datetime.fromisoformat(last["at"])+dt.timedelta(seconds=int(retry)) if retry is not None and retry.isdigit() else None
                        if retry and deadline is None:
                            import email.utils
                            deadline=email.utils.parsedate_to_datetime(retry)
                        if deadline and deadline>dt.datetime.now(dt.timezone.utc):delay=deadline.isoformat()
                    except (ValueError,TypeError,OverflowError):pass
                if delay:
                    f=futures.Future();f.set_result({"http":429,"headers":json.loads(last["headers"]) | {"Retry-After":str(max(1,int((dt.datetime.fromisoformat(delay)-dt.datetime.now(dt.timezone.utc)).total_seconds())))}, "error":"Retry-After; request skipped","elapsed_ms":0});pending.append(f)
                else:pending.append(pool.submit(fetcher,c,prev[c["id"]]))
            results=[f.result() for f in pending]
        for c,r in zip(configs,results):
            sid=c["id"]; p=prev[sid]; at=utc(); body=r.get("body"); h=r.get("headers",{}); code=r.get("http"); error=r.get("error"); sha=digest(body) if body is not None else None; count=None
            if not p:db.execute("INSERT INTO sources(id,config) VALUES(?,?)",(sid,canonical(c)))
            status="error"
            if code==304 and p and p["baseline"] and not error:
                status="not_modified";count=p["last_count"]
                db.execute("UPDATE sources SET last_success=? WHERE id=?",(at,sid))
                # 304 says previous representation unchanged; no fabricated new body hash.
                db.execute("UPDATE entries SET last_seen=? WHERE source=? AND active=1 AND missing=0 AND last_seen=?",(at,sid,p["last_success"]))
            elif code==200 and not error and body is not None:
                db.execute("SAVEPOINT source_update")
                try:
                    records=parse(c,body);count=len(records)
                    if c["complete"] and p and p["last_count"] and count < .8*p["last_count"]:raise ValueError("catalog count fell >20%; baseline retained")
                    partial=bool(header(h,"Link") and 'rel="next"' in header(h,"Link")) or code==206
                    if c["complete"] and partial:raise ValueError("unexpected pagination of full catalog")
                    status="ok_full" if c["complete"] else "ok_window"
                    baseline=not p or not p["baseline"]
                    old={row["raw_id"]:row for row in db.execute("SELECT * FROM entries WHERE source=?",(sid,))}
                    def event(raw,kind,rec,before=None,after=None):
                        db.execute("INSERT INTO events(run,source,raw_id,kind,at,record,before,after) VALUES(?,?,?,?,?,?,?,?)",(run,sid,raw,kind,at,canonical(rec),canonical(before),canonical(after)))
                    for raw,rec in records.items():
                        o=old.get(raw); value=canonical(rec)
                        if not o:
                            db.execute("INSERT INTO entries(source,raw_id,record,first_seen,last_seen) VALUES(?,?,?,?,?)",(sid,raw,value,at,at))
                            if not baseline:event(raw,"new_observation",rec)
                        else:
                            prior=json.loads(o["record"])
                            if not o["active"]:event(raw,"listing_returned",rec)
                            if prior.get("pricing")!=rec.get("pricing"):event(raw,"pricing_metadata_changed",rec,prior.get("pricing"),rec.get("pricing"))
                            changes={k:{"before":prior.get(k),"after":rec.get(k)} for k in set(prior)|set(rec) if k!="pricing" and prior.get(k)!=rec.get(k)}
                            if changes:event(raw,"metadata_changed",rec,None,changes)
                            db.execute("UPDATE entries SET record=?,last_seen=?,missing=0,active=1 WHERE source=? AND raw_id=?",(value,at,sid,raw))
                    # For full catalog require two successful comparable absences; only report suspected delisting, not shutdown.
                    if c["complete"]:
                        for raw,o in old.items():
                            if raw not in records and o["active"]:
                                n=o["missing"]+1; active=int(n<2)
                                db.execute("UPDATE entries SET missing=?,active=? WHERE source=? AND raw_id=?",(n,active,sid,raw))
                                if not active:event(raw,"suspected_catalog_removal",json.loads(o["record"]))
                    # Window feeds are never interpreted as removals.
                    if baseline:status+="_baseline"
                    elif not c["complete"] and not any(raw in old and old[raw]["last_seen"]==p["last_success"] for raw in records):
                        status="ok_window_gap"
                    db.execute("UPDATE sources SET last_count=?,last_success=?,etag=?,modified=?,last_hash=?,baseline=1 WHERE id=?",(count,at,header(h,"ETag"),header(h,"Last-Modified"),sha,sid))
                    db.execute("RELEASE source_update")
                except (ValueError,KeyError,TypeError,ET.ParseError,OverflowError) as e:
                    db.execute("ROLLBACK TO source_update");db.execute("RELEASE source_update");error=str(e);status="invalid_response"
            elif code==304:error="304 without baseline"
            elif not error:error="unexpected response"
            subset={k:v for k,v in h.items() if k.lower() in {"link","etag","last-modified","ratelimit","ratelimit-policy","retry-after","x-ratelimit-limit","x-ratelimit-remaining","content-type"}}
            db.execute("INSERT INTO coverage VALUES(?,?,?,?,?,?,?,?,?,?,?)",(run,sid,c["url"],at,code,status,count,sha,r.get("elapsed_ms",0),canonical(subset),error))
        db.execute("UPDATE runs SET finished=? WHERE id=?",(utc(),run));db.commit()
    except BaseException:db.rollback();raise
    return run
def report(db, hours=48, limit=120):
    r=db.execute("SELECT * FROM runs ORDER BY id DESC LIMIT 1").fetchone()
    if not r:return {"status":"no_runs"}
    cov=[dict(x) for x in db.execute("SELECT * FROM coverage WHERE run=? ORDER BY source",(r["id"],))]
    cutoff=(dt.datetime.now(dt.timezone.utc)-dt.timedelta(hours=hours)).isoformat()
    total=db.execute("SELECT count(*) FROM events WHERE at>=?",(cutoff,)).fetchone()[0]
    # First evidence, not significance; prioritize named catalog and official repository signals over global HF noise.
    rows=db.execute("""SELECT * FROM events WHERE at>=? ORDER BY CASE WHEN source='hf-recent' THEN 2 WHEN kind='metadata_changed' THEN 1 ELSE 0 END, id DESC LIMIT ?""",(cutoff,limit))
    events=[]
    for row in rows:
        x=dict(row)
        for k in ("record","before","after"):x[k]=json.loads(x[k])
        e=db.execute("SELECT first_seen,last_seen FROM entries WHERE source=? AND raw_id=?",(x["source"],x["raw_id"])).fetchone()
        x.update(dict(e));events.append(x)
    return {"run":dict(r),"coverage":cov,"window_hours":hours,"total_events":total,"omitted_events":total-len(events),"candidate_events":events,"warning":"Signals only; not releases, GA, significance or verified removals. Coverage is limited; confirm primary sources. No LLM invoked."}
def atomic_json(path,obj):
    path.parent.mkdir(parents=True,exist_ok=True); tmp=path.with_suffix(path.suffix+".tmp")
    with tmp.open("w",encoding="utf-8") as f:
        json.dump(obj,f,ensure_ascii=False,indent=2);f.write("\n");f.flush();os.fsync(f.fileno())
    os.replace(tmp,path)
def main():
    p=argparse.ArgumentParser();p.add_argument("command",choices=["collect","report"]);p.add_argument("--config",type=Path,default=Path(__file__).with_name("sources.json"));p.add_argument("--db",type=Path,default=Path("state/radar.sqlite"));p.add_argument("--output",type=Path,default=Path("state/report.json"));p.add_argument("--hours",type=int,default=48);p.add_argument("--limit",type=int,default=120)
    a=p.parse_args();db=connect(a.db)
    if a.command=="collect":process(db,json.loads(a.config.read_text()))
    r=report(db,a.hours,a.limit);atomic_json(a.output,r)
    print(json.dumps({"run":r.get("run"),"coverage":[{k:c[k] for k in ("source","http","status","count","elapsed_ms","error")} for c in r.get("coverage",[])],"events":r.get("total_events"),"omitted":r.get("omitted_events")},ensure_ascii=False,indent=2))
if __name__=="__main__":main()
