"""Platform window reuse, lossless session paging and local HTTP/UI regression tests."""
from contextlib import closing
import gzip
import http.client
from http.server import ThreadingHTTPServer
import json
from pathlib import Path
import re
import shutil
import sqlite3
import subprocess
import tempfile
import threading
import time
import unittest
from unittest.mock import patch
from urllib.parse import urlencode

from agent_confluo import aggregator as agg, server
from agent_confluo.cache import TelemetryStore


class Wave3Tests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        self.now = time.time()
        self.kw = dict(cache_dir=root / "cache", agy_root=root / "agy", codex_root=root / "codex",
                       claude_root=root / "cl", pi_root=root / "pi", skydive_root=root / "sky", t3_db_paths=[])
        self.store = TelemetryStore(**self.kw)
        self.addCleanup(self.store.close)
        self.store.t3_detected = True
        self.store.last_scan_ts = self.now + 10000
        sky = root / "sky/Tasks/t1/primary.sqlite3"
        sky.parent.mkdir(parents=True)
        with closing(sqlite3.connect(sky)) as con:
            con.execute("CREATE TABLE tasks (id INTEGER PRIMARY KEY, record BLOB, wire_bytes INTEGER)")
            con.execute("CREATE TABLE history_items (id TEXT PRIMARY KEY, kind TEXT, created REAL, "
                        "expires_at REAL, revision INTEGER, record BLOB)")
            con.execute("INSERT INTO tasks VALUES (1, ?, 10)", (json.dumps(
                {"id": "t1", "title": "Sky", "created_at": self.now - 1200}).encode(),))
            con.execute("INSERT INTO history_items VALUES ('h1', 'command', ?, ?, 1, ?)",
                        (self.now - 900, self.now + 86400, b'{"task_ids":["t1"]}'))
            con.commit()
        with closing(self.store._connect()) as db:
            for p in ("Antigravity", "Codex", "Pi", "Grok Build", "DSH"):
                self.add(db, p, "root", 100, "A")
                self.add(db, p, "root", 90, "B", turn=2)
                self.add(db, p, "child", 80, "A", parent="root")
                self.add(db, p, "grandchild", 70, "B", parent="child")
                self.add(db, p, "remote", 75, "C", client="t3")
            for i in range(12):
                self.add(db, "Codex", f"batch-{i:02}", 10+i, "A", title=" CI   RUN " if i % 2 else "ci run")
            self.add(db, "Codex", "cross", 35*86400, "B", title="CI run")
            self.add(db, "Codex", "cross", 9, "B", title="CI run", turn=2)
            db.commit()

    def add(self, db, pf, sid, age, model, turn=1, parent="", client="native", title=""):
        db.execute("INSERT OR IGNORE INTO sessions(platform,session_id,file_path,title,client,parent_session_id) "
                   "VALUES (?,?,?,?,?,?)", (pf, sid, "log", title or sid, client, parent))
        db.execute("""INSERT INTO calls(platform,session_id,call_id,file_path,ts,model_raw,model_display,model_sub,
                   client,uncached_input,cache_read,cache_write,output_tokens,reasoning_tokens,total_input,
                   total_tokens,cost_usd,saved_usd,duration_sec,ttft_sec,turn_index,has_native_timing,
                   is_error,error_kind,error_summary,gap_sec)
                   VALUES (?,?,?,'log',?,?,?,'sub',?,100,0,0,200,20,100,300,0.13,0.01,2,0.5,?,1,?,'api','err',8)""",
                   (pf, sid, f"{sid}-{turn}", self.now-age, model, model, client, turn, int(sid == "child")))

    def snap(self, **kwargs):
        return agg.build_live_snapshot(self.store, now_ts=self.now, include_turns=False, **kwargs)

    def test_partition_equivalence_and_model_switch(self):
        for client in ("all", "native", "t3"):
            for scope in ({}, {"pf": "Codex"}, {"pf": "Antigravity"}, {"mod": "B", "mod_pf": "Codex"},
                          {"pf": "Codex", "mod": "B"}, {"mod": "B"}, {"pf": "Claude Code"}):
                with self.subTest(client=client, scope=scope):
                    self.store.clear_window_parts()
                    self.snap(client=client, sessions_page=1)
                    warm = self.snap(client=client, sessions_page=1, **scope)
                    self.store.clear_window_parts()
                    cold = self.snap(client=client, sessions_page=1, **scope)
                    for key in ("kpi", "harnesses", "series", "models", "diagnostics", "sessions", "sessionPage"):
                        self.assertEqual(warm[key], cold[key], key)
                    if scope == {"mod": "B", "mod_pf": "Codex"} and client == "all":
                        self.assertIn("model_switch", str(warm["series"]["agg"]["cacheMissBreak"]))
        self.assertTrue(self.store._window_parts)
        self.assertLessEqual(self.store._window_part_bytes, 24 * 1024 * 1024)
        self.store.reconcile_external_db_gen(self.store._last_db_gen + 1)
        self.assertFalse(self.store._window_parts)
        self.assertEqual(self.store._window_part_bytes, 0)

    def test_one_platform_write_and_annual_cache(self):
        s = self.store
        self.snap(sessions_page=1)
        self.assertTrue(s._annual_pf_sql_cache)
        self.assertIsNotNone(s._codex_sids_cache)
        self.assertTrue(all(k[3] == s.db_epoch for k in s._annual_pf_sql_cache))
        with closing(s._connect()) as db:
            self.add(db, "Antigravity", "new", 3, "A")
            db.commit()
        s.platform_revisions["Antigravity"] += 1
        s.revision += 1
        sql = []
        orig = s._connect

        def traced(**kw):
            con = orig(**kw)
            con.set_trace_callback(sql.append)
            return con

        with patch.object(s, "_connect", side_effect=traced):
            data = self.snap(pf="Codex", sessions_page=1)
            annual = [q for q in sql if "GROUP BY d_iso" in q]
            scans = [q for q in sql if "INDEXED BY idx_calls_pf_ts_turn" in q]
            for queries in (annual, scans):
                self.assertEqual(len(queries), 1, queries)
                self.assertIn("'Antigravity'", queries[0])
            sql.clear()
            self.snap(mod="B", mod_pf="Codex", sessions_page=1)
            scans = [q for q in sql if "INDEXED BY idx_calls_pf_ts_turn" in q]
            self.assertEqual(len(scans), 1)
            self.assertIn("'Codex'", scans[0])
            self.assertNotIn("model_display =", scans[0])
        self.assertEqual(next(h["calls"] for h in data["harnesses"] if h["id"] == "Antigravity"), 6)
        s.clear_window_parts()
        self.assertEqual(data, self.snap(pf="Codex", sessions_page=1))

    def test_existing_v20_index_and_deferred_publication(self):
        with closing(self.store._connect()) as con:
            self.assertEqual(con.execute("PRAGMA user_version").fetchone()[0], 20)
            con.execute("DROP INDEX idx_calls_pf_ts_turn")
        with closing(TelemetryStore(**self.kw)) as other, closing(other._connect()) as con:
            plan = con.execute("EXPLAIN QUERY PLAN SELECT ts, turn_index FROM calls "
                               "WHERE platform=? AND ts>=? AND ts<? ORDER BY ts,turn_index", ("Pi", 0, 1))
            self.assertIn("idx_calls_pf_ts_turn", str([tuple(row) for row in plan]))
        orig = self.store.get_source_summary

        def advance(**kw):
            self.store.revision += 1
            return orig(**kw)

        with patch.object(self.store, "get_source_summary", side_effect=advance):
            self.snap(sessions_page=1)
        self.assertFalse(self.store._window_parts)
        self.assertFalse(self.store._annual_pf_sql_cache)
        self.assertIsNone(self.store._codex_sids_cache)

    def test_page_order_rollups_and_member_digests(self):
        for scope in ({}, {"pf": "Codex"}, {"client": "native"}, {"client": "t3"}, {"mod": "B"}):
            full = self.snap(**scope)["sessions"]
            if not scope:
                self.assertEqual(sum(bool(s.get("isSkydive")) for s in full), 1)
            for fold in (True, False):
                with self.subTest(fold=fold, **scope):
                    def page(i):
                        return self.snap(sessions_page=i, sessions_page_size=3, fold_batch=fold, **scope)
                    top = page(1)
                    meta = top["sessionPage"]
                    self.assertEqual(meta["totalMain"], len(full))
                    self.assertEqual(meta["totalChild"], sum(len(s["children"]) for s in full))
                    self.assertEqual(meta["totalSkydive"], sum(bool(s.get("isSkydive")) for s in full))
                    display = top["sessions"] + [s for i in range(2, meta["totalPages"]+1) for s in page(i)["sessions"]]
                    self.assertEqual(meta["totalDisplay"], len(display))
                    members = [s for s in full if s["rawId"].startswith("batch-")]
                    if not fold or not members:
                        self.assertEqual(full, display)
                        continue
                    self.assertEqual(meta["totalBatchCollapsed"], 12)
                    group, = [s for s in display if s.get("isBatchGroup")]
                    self.assertEqual(group["membersTotal"], 12)
                    self.assertEqual(group["members"], members[:10])
                    rest = self.snap(sessions_page=1, sessions_only=True, batch_key=group["batchKey"], batch_page=2, **scope)
                    self.assertEqual(rest["members"], members[10:])
                    for field in ("totK", "outK", "cost", "durSec"):
                        self.assertAlmostEqual(group[field], sum(s["rollup"][field] for s in members))
                    self.assertEqual(group["startedTs"], min(s["startedTs"] for s in members))
                    self.assertEqual(group["lastTs"], max(s["lastTs"] for s in members))
                    self.assertEqual([s for item in display for s in (members if item is group else [item])], full)

    def test_only_visible_metrics_and_digests_are_materialized(self):
        with (
            patch.object(agg, "_compute_session_metrics_t", wraps=agg._compute_session_metrics_t) as metrics,
            patch.object(agg, "_compute_turns_ver_from_enriched", wraps=agg._compute_turns_ver_from_enriched) as digest,
            patch.object(agg, "_fetch_canonical_turns_ver", wraps=agg._fetch_canonical_turns_ver) as fetch,
        ):
            first = self.snap(pf="Codex", sessions_page=1, sessions_page_size=1, fold_batch=False)
            self.assertEqual(first["sessions"][0]["rawId"], "cross")
            self.assertEqual(metrics.call_count, 1)
            digest.assert_not_called()
            self.assertEqual(fetch.call_args.args[1], [("Codex", "cross")])
            self.assertEqual(first["sessions"][0]["mainCalls"], 2)
            metrics.reset_mock()
            fetch.reset_mock()
            digest.reset_mock()
            group = self.snap(pf="Codex", sessions_page=2, sessions_page_size=1)["sessions"][0]
            self.assertEqual(group["membersTotal"], 12)
            self.assertEqual(metrics.call_count, 10)
            self.assertEqual(digest.call_count, 10)
            fetch.assert_not_called()

    def test_partition_lru_and_stale_during_page_build(self):
        store = self.store
        for i in range(48):
            store.put_window_part((i,), i, 1)
        self.assertEqual(store.get_window_part((0,)), 0)
        store.put_window_part((48,), 48, 1)
        self.assertIsNone(store.get_window_part((1,)))
        self.assertEqual(len(store._window_parts), 48)
        store.put_window_part((49,), 49, 24 * 1024 * 1024)
        self.assertEqual(list(store._window_parts), [(49,)])
        ctx = server.ConfluoContext(store)
        orig = store.get_source_summary

        def advance(**kw):
            store.revision += 1
            return orig(**kw)

        with patch.object(store, "get_source_summary", side_effect=advance):
            result = ctx.session_page({"rev": [str(store.revision)]})
        self.assertTrue(result["stale"])
        self.assertNotIn("sessions", result)

    def test_http_stale_paging_and_lazy_gzip(self):
        ctx = server.ConfluoContext(self.store)
        with ThreadingHTTPServer(("127.0.0.1", 0), server._make_handler(ctx)) as srv:
            ctx.bound_port = srv.server_port
            thread = threading.Thread(target=srv.serve_forever, args=(0.01,), daemon=True)
            thread.start()
            try:
                with closing(http.client.HTTPConnection(*srv.server_address, timeout=4)) as conn:
                    def get(path, encoding="identity"):
                        conn.request("GET", path, headers={"Accept-Encoding": encoding})
                        resp = conn.getresponse()
                        raw = resp.read()
                        self.assertEqual(resp.status, 200)
                        if encoding == "gzip":
                            self.assertEqual(resp.getheader("Content-Encoding"), "gzip")
                            raw = gzip.decompress(raw)
                        return json.loads(raw)
                    path = "/api/snapshot?sess_page=1&sess_page_size=2&fold_batch=1"
                    with patch.object(server.gzip, "compress", wraps=gzip.compress) as compress:
                        first = get(path)
                        ctx.get_snapshot_bytes(rng="7d", pf="all", client="all", mod=None, skip_sync=True)
                        compress.assert_not_called()
                        for _ in range(2):
                            self.assertEqual(first, get(path, "gzip"))
                        compress.assert_called_once()
                        self.assertEqual(compress.call_args.kwargs["compresslevel"], 1)
                    self.assertEqual(len(first["sessions"]), 2)
                    m = first["sessionPage"]
                    base = "/api/sessions?" + urlencode(dict(rev=m["rev"], db_gen=m["dbGen"], aux_rev=m["auxRev"],
                                                            slot=m["slot"], page_size=2))
                    self.assertEqual(first["sessions"], get(base)["sessions"])
                    second = get(base + "&page=2")
                    self.assertEqual(second["sessionPage"]["page"], 2)
                    self.assertNotEqual(first["sessions"], second["sessions"])
                    group = next(x for x in first["sessions"] if x.get("isBatchGroup"))
                    self.assertEqual(len(get(base + "&" + urlencode(
                        dict(batch_key=group["batchKey"], batch_page=2)))["members"]), 2)
                    self.assertFalse(get(path.replace("fold_batch=1", "fold_batch=0"))["sessionPage"]["foldBatch"])
                    for field in ("aux_revision", "revision", "_last_db_gen"):
                        with patch.object(self.store, field, getattr(self.store, field)+1):
                            self.assertTrue(get(base)["stale"])
            finally:
                srv.shutdown()
                thread.join(2)

    @unittest.skipUnless(shutil.which("node"), "requires Node")
    def test_local_ui_and_cloud_fallback(self):
        html = (Path(server.__file__).parent / "web/index.html").read_text(encoding="utf-8")
        script, = re.findall(r"<script>(.*?)</script>", html, re.S)
        subprocess.run(["node", "--check"], input=script, text=True, encoding="utf-8", check=True, timeout=10)

        def section(a, b):
            return script[script.index(a):script.index(b, script.index(a))]

        source = "\n".join((
            section("let _rangeLoadingTimer", "function _normRev"),
            section("function _syncModelSelection()", "async function updateScopeAndRender"),
            section("let _sessPageSeq", "function renderSessionsOnly"),
            section("function renderSessionsSection", "function wireSessionsSection"),
            section("function _putSnapMemCache", "function _patchCachedQuotas"),
            section("function _localPageParams", "function _isSnapEntryFresh"),
        ))
        harness = r"""
const assert = require('node:assert/strict');
const flags = () => {
  const set = new Set();
  return {remove:k=>set.delete(k),toggle:(k,b)=>b?set.add(k):set.delete(k),contains:k=>set.has(k)};
};
const el = () => ({classList:flags(),dataset:{},innerHTML:'',style:{setProperty(k,v){this[k]=v},
  removeProperty(k){delete this[k]}},setAttribute(k,v){this[k]=v}});
const elements = {'app':el(),'sess-count':el(),'sess-box':el(),'sess-pager':el()};
const badge=el(),row=el(),other=el();
row.dataset={mod:'A',modPf:'Codex'};other.dataset={mod:'B',modPf:'Pi'};
row.querySelector=()=>badge;other.querySelector=()=>null;
const document={getElementById:id=>elements[id],querySelectorAll:()=>[row,other]};
const ST={serverMode:'live',rng:'7d',pf:'all',client:'all',theme:'day',installed:{Codex:true},
          sessPage:2,sessPageSize:1,foldBatchOneTurn:true,openBatchGroups:new Set(['g']),batchGroupPage:{}};
const H_MAP={Codex:{colKey:'c'}},THEMES={day:{c:'red'}};
let timer=null,delay=0;
const setTimeout=(fn,ms)=>{timer=fn;delay=ms;return 1},clearTimeout=()=>{timer=null};
_setRangeLoadingUI(true); assert.equal(delay,120);assert(!elements.app.classList.contains('is-range-loading'));
_setRangeLoadingUI(false);assert.equal(timer,null);
_setRangeLoadingUI(true);timer();assert(elements.app.classList.contains('is-range-loading'));_setRangeLoadingUI(false);
ST.mod='A';ST.modPf='Codex';_syncModelSelection();
assert(row.classList.contains('sel'));assert(other.classList.contains('dim'));
assert.equal(row['aria-pressed'],'true');assert.equal(row.style['--sel-col'],'red');
ST.mod=null; ST.modPf=null; _syncModelSelection();
assert(!row.classList.contains('sel'));assert(!other.classList.contains('dim'));assert(badge.classList.contains('hidden'));
const L=(a,b)=>b,escHtml=String,fmtSec=String,scheduleVisibleSessionsPrefetch=()=>{};
let _skyBinsMap, _SESS_RENDER_CTX=null;
const group={id:'b',isBatchGroup:true,batchKey:'g',pf:'Codex',title:'Group',model:'A',count:12,
             totK:1,outK:1,cost:1,durSec:1,cache:0,members:[{rawId:'second-page'}],
             membersPage:2,membersPageSize:10,membersTotal:12};
const info={paged:true,page:2,pageSize:1,totalMain:15,totalDisplay:4,totalPages:4,
            totalSkydive:1,totalChild:2,totalBatchCollapsed:12,foldBatch:true,rev:3,dbGen:6,auxRev:2,slot:1};
const snap=ST.snap={sessions:[group],sessionPage:info};
const render=s=>renderSessionsSection({snap:s,t:{},hById:{},rngLabel:'7d'},{skipWire:true});
render(snap);
assert.match(elements['sess-box'].innerHTML,/second-page/);
assert.match(elements['sess-count'].textContent,/15 sessions/);
assert.match(elements['sess-pager'].innerHTML,/data-spage="4"/);
const params=new URLSearchParams();
_localPageParams(params);assert.equal(params.get('sess_page'),'2');
_localPageParams(params,1);assert.equal(params.get('sess_page'),'1');
assert(_pageSettingsMatch({data:snap}));
assert(!_pageSettingsMatch({data:snap},1));
assert(!_pageSettingsMatch({data:{sessionPage:{...info,foldBatch:false}}}));
const _snapMemCache=new Map([['key','first']]);
_putSnapMemCache('key',snap);
assert.equal(_snapMemCache.get('key'),'first');
for(const mode of ['cloud','demo']){
  ST.isCloud=mode==='cloud';ST.serverMode=ST.isCloud?'live':'demo';
  const p=new URLSearchParams();_localPageParams(p);assert.equal(p.size,0);
  render({sessions:[group,{...group,title:'Fallback',batchKey:'fallback'}]});
  assert.match(elements['sess-box'].innerHTML,/Fallback/);
}
ST.serverMode='live'; ST.isCloud=false;
let refreshed=0,rendered=0,_snapInFlightKind=null;
const _abortInFlightSnapshot=()=>{},refreshes=[];
const fetchSnapshot=async opts=>{
  const params=new URLSearchParams();
  _localPageParams(params,ST.sessPage);
  refreshes.push({params,opts});
  ST.snap={...ST.snap,sessionPage:{...info,page:ST.sessPage,foldBatch:ST.foldBatchOneTurn,
    rev:7,dbGen:9,auxRev:4,slot:3}};
  return {ok:true,applied:true};
};
const _currentScopeKey=()=>'key',renderSessionsOnly=()=>rendered++,
  _reconcileFullTurnsCache=()=>{},autoSyncLocalLogs=()=>refreshed++;
const pending=[];
let fetch=url=>new Promise(resolve=>pending.push(data=>resolve({ok:true,json:async()=>data,url})));
(async()=>{
  const a=_fetchSessionPage(1),b=_fetchSessionPage(3);
  pending[1]({ok:true,sessionPage:{...info,page:3},sessions:[group]});await b;
  pending[0]({ok:true,sessionPage:{...info,page:1},sessions:[]});await a;
  assert.equal(ST.sessPage,3);assert.equal(rendered,1);assert.equal(snap.sessionPage.page,2);
  const stale=_fetchSessionPage(2);pending[2]({ok:false,stale:true});await stale;
  assert.equal(ST.sessPage,2);assert.equal(refreshes[0].params.get('sess_page'),'2');
  assert(refreshes[0].opts.bypassCache && refreshes[0].opts.noEtag);
  const toggle=_fetchSessionPage(1,null,1,false);pending[3]({ok:false,stale:true});await toggle;
  assert.equal(ST.foldBatchOneTurn,false);assert.equal(refreshes[1].params.get('fold_batch'),'0');
  assert.equal(ST.sessPage,1);assert.equal(refreshed,0);
  ST.snap=snap;ST.sessPage=2;ST.foldBatchOneTurn=true;
  const urls=[];
  fetch=async url=>{
    urls.push(new URL(url,'http://localhost').searchParams);
    return {ok:true,json:async()=>urls.length<3 ? {ok:false,stale:true}
      : {ok:true,members:[{rawId:'latest'}],membersPage:2,membersPageSize:10,membersTotal:12}};
  };
  await _fetchSessionPage(2,'g',2);
  assert.equal(urls.length,3);assert.equal(urls[0].get('rev'),'3');
  assert.equal(urls[1].get('rev'),'7');assert.equal(urls[1].get('db_gen'),'9');
  for (const k of ['rev','db_gen','aux_rev','slot']) assert(!urls[2].has(k));
  assert.equal(urls[2].get('batch_page'),'2');assert.equal(refreshes[2].params.get('sess_page'),'2');
  assert.equal(ST.snap.sessions[0].members[0].rawId,'latest');assert.equal(refreshed,0);
})().catch(err=>{console.error(err);process.exitCode=1});
"""
        subprocess.run(["node"], input=source + harness, text=True, encoding="utf-8", check=True, timeout=10)
