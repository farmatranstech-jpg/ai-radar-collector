import json, tempfile, unittest
from pathlib import Path
import collector as c

class CollectorTest(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory()
        self.path=Path(self.temp.name)/"state.sqlite"
        self.db=c.connect(self.path)
        self.cfg={"id":"s","kind":"catalog","url":"https://example.invalid/models","min_count":1,"complete":True}
        self.initial=[{"id":f"dev/model-{i}","created":1700000000,"pricing":{"prompt":"0.000001"}} for i in range(10)]
    def tearDown(self):self.db.close();self.temp.cleanup()
    def cycle(self,records=None,http=200,headers=None,error=None,body=None):
        if body is None and records is not None:body=json.dumps({"data":records} if self.cfg["kind"]=="catalog" else records).encode()
        return c.process(self.db,[self.cfg],lambda *_:{"http":http,"body":body,"headers":headers or {},"error":error,"elapsed_ms":5})
    def events(self):
        return [dict(r) for r in self.db.execute("SELECT * FROM events ORDER BY id")]
    def coverage(self):
        return dict(self.db.execute("SELECT * FROM coverage ORDER BY run DESC LIMIT 1").fetchone())
    def test_baseline_new_repeat(self):
        self.cycle(self.initial);self.assertEqual(self.events(),[])
        more=self.initial+[{"id":"dev/new","created":1700000001}]
        self.cycle(more);self.cycle(more)
        self.assertEqual([e["kind"] for e in self.events()],["new_observation"])
        self.assertEqual(self.events()[0]["raw_id"],"dev/new")
        self.assertTrue(self.coverage()["sha256"])
    def test_new_milestone_separate_source(self):
        self.cycle(self.initial)
        hf={"id":"hf","kind":"hf","url":"https://example.invalid/hf","min_count":1,"complete":False}
        c.process(self.db,[hf],lambda *_:{"http":200,"body":b'[{"id":"dev/initial"}]',"headers":{}})
        c.process(self.db,[hf],lambda *_:{"http":200,"body":b'[{"id":"dev/initial"},{"id":"dev/model-0"}]',"headers":{}})
        e=self.events()[0];self.assertEqual(e["source"],"hf");self.assertEqual(json.loads(e["record"])["milestone"],"repository_seen")
    def test_price_change_normalizes(self):
        self.cycle(self.initial)
        more=json.loads(json.dumps(self.initial));more[0]["pricing"]["prompt"]="1e-6";self.cycle(more);self.assertEqual(self.events(),[])
        more[0]["pricing"]["prompt"]="0.000002";self.cycle(more);self.cycle(more)
        self.assertEqual([e["kind"] for e in self.events()],["pricing_metadata_changed"])
        self.assertEqual(json.loads(self.events()[0]["before"])["prompt"],"0.000001")
    def test_error_empty_schema_pagination_shrink(self):
        self.cycle(self.initial)
        for kwargs in ({"http":503,"error":"HTTP 503"},{"records":[]},{"body":b'{"unexpected":[]}'},{"records":self.initial,"headers":{"Link":'<https://example.invalid/next>; rel="next"'}},{"records":self.initial[:4]}):
            self.cycle(**kwargs);self.assertIn(self.coverage()["status"],["error","invalid_response"])
        self.assertEqual(self.events(),[]);self.assertEqual(self.db.execute("SELECT count(*) FROM entries").fetchone()[0],10)
    def test_two_comparable_absences_and_return(self):
        self.cycle(self.initial);self.cycle(self.initial[:-1]);self.cycle(http=500,error="HTTP 500");self.assertEqual(self.events(),[])
        self.cycle(self.initial[:-1]);self.cycle(self.initial[:-1]);self.cycle(self.initial)
        self.assertEqual([e["kind"] for e in self.events()],["suspected_catalog_removal","listing_returned"])
    def test_window_never_delists(self):
        self.cfg.update(kind="hf",complete=False)
        self.cycle(self.initial);self.cycle([{"id":"dev/new"}]);self.assertEqual(self.coverage()["status"],"ok_window_gap")
        self.cycle([{"id":"dev/new"}]);self.assertEqual([e["kind"] for e in self.events()],["new_observation"])
    def test_304_no_body_hash(self):
        self.cycle(self.initial,headers={"ETag":"test"});self.cycle(http=304);self.assertEqual(self.coverage()["status"],"not_modified")
        self.assertIsNone(self.coverage()["sha256"]);self.assertEqual(self.events(),[])
    def test_304_without_baseline(self):
        self.cycle(http=304);self.assertEqual(self.coverage()["status"],"error")
        self.cycle(self.initial);self.assertEqual(self.events(),[])
    def test_retry_after(self):
        self.cycle(self.initial);self.cycle(http=429,headers={"Retry-After":"600"},error="HTTP 429")
        def forbidden(*_):raise AssertionError("HTTP retried against Retry-After")
        c.process(self.db,[self.cfg],forbidden)
        self.assertEqual(self.coverage()["elapsed_ms"],0);self.assertIn("skipped",self.coverage()["error"])
    def test_transaction_rollback_and_restart(self):
        self.cycle(self.initial)
        def fail(*_):raise RuntimeError("interruption")
        with self.assertRaises(RuntimeError):c.process(self.db,[self.cfg],fail)
        self.db.close();self.db=c.connect(self.path)
        self.assertEqual(self.db.execute("SELECT count(*) FROM runs").fetchone()[0],1)
        self.cycle(self.initial+[{"id":"new"}]);self.assertEqual(len(self.events()),1)
    def test_duplicate_rejected(self):
        self.cycle(self.initial);self.cycle(self.initial+[self.initial[0]])
        self.assertEqual(self.coverage()["status"],"invalid_response");self.assertEqual(self.events(),[])
    def test_atomic_report(self):
        self.cycle(self.initial);path=Path(self.temp.name)/"report.json";c.atomic_json(path,c.report(self.db))
        self.assertEqual(json.loads(path.read_text())["total_events"],0);self.assertFalse(path.with_suffix(".json.tmp").exists())
    def test_atom_uses_update_not_release_date(self):
        self.cfg.update(kind="atom",complete=False)
        body=b'<feed xmlns="http://www.w3.org/2005/Atom"><entry><id>one</id><updated>2026-12-01T00:00:00Z</updated><title>Release</title><link rel="alternate" href="https://example.invalid/release"/><content>notes</content></entry></feed>'
        self.cycle(body=body)
        r=json.loads(self.db.execute("SELECT record FROM entries").fetchone()[0]);self.assertEqual(r["event_time_type"],"entry_updated_not_release_date")
    def test_toolradar_baseline_repeat_and_date_semantics(self):
        self.cfg.update(kind="toolradar",complete=False)
        def item(id,kind="price"):
            return {"id":id,"kind":kind,"tool":{"name":"Example","slug":"example","url":"https://example.invalid/tool"},
                    "source_url":"https://vendor.invalid/pricing","observed_at":"2026-12-29T10:00:00Z" if kind=="price" else None,
                    "published_at":"2026-12-29T09:00:00Z","effective_at":None,"pricing_event":{"type":"corrected"} if kind=="price" else None,
                    "summary":"DO NOT STORE this prose"}
        def feed(items):return json.dumps({"items":items}).encode()
        self.cycle(body=feed([item("a")]))
        self.cycle(body=feed([item("a"),item("b","update")]))
        self.cycle(body=feed([item("a"),item("b","update")]))
        self.assertEqual(len(self.events()),1)
        records={r["raw_id"]:json.loads(r["record"]) for r in self.db.execute("SELECT * FROM entries")}
        self.assertEqual(records["a"]["event_time_type"],"toolradar_observed_not_effective")
        self.assertIsNone(records["a"]["effective_time"])
        self.assertEqual(records["b"]["event_time_type"],"toolradar_post_published_not_release_date")
        self.assertNotIn("summary",records["a"])
    def test_compact_retains_gap_and_publisher_under_churn(self):
        def run(cfg,items):
            return c.process(self.db,[cfg],lambda *_:{"http":200,"body":json.dumps({"data":items} if cfg["kind"]=="catalog" else items).encode(),"headers":{}})
        def cfg(id,kind,complete):return {"id":id,"kind":kind,"url":"https://example.invalid/"+id,"min_count":1,"complete":complete}
        h=cfg("hf-recent","hf",False);cat=cfg("openrouter","catalog",True);pub=cfg("hf-qwen","hf",False)
        run(h,[{"id":"before"}]);run(cat,[{"id":str(i),"pricing":{"prompt":"1"}} for i in range(50)]);run(pub,[{"id":"old"}])
        run(pub,[{"id":"old"},{"id":"publisher/new"}])
        run(cat,[{"id":str(i),"pricing":{"prompt":"2"}} for i in range(50)])
        run(h,[{"id":str(i)} for i in range(300)])
        # Coverage for the latest run is explicit; simulate all sources within one run for the gap.
        r=c.compact_report(self.db); self.assertEqual(r["total_events"],351)
        self.assertEqual(sum(x["total"] for x in r["counts_by_source_kind"]),351)
        self.assertEqual(sum(x["omitted"] for x in r["counts_by_source_kind"]),r["omitted_events"])
        self.assertEqual(sum(x["shown"] for x in r["counts_by_source_kind"]),r["shown_events"])
        self.assertTrue(any(e["raw_id"]=="publisher/new" for e in r["candidate_events"]))
        self.assertTrue(any(x["status"]=="ok_window_gap" for x in r["coverage"]))
        self.assertLess(r["lanes"]["global_repository"]["shown"],6)
if __name__=="__main__":unittest.main()
