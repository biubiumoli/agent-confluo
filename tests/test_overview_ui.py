from pathlib import Path
import shutil
import subprocess
import unittest


HTML = (Path(__file__).resolve().parents[1] / "agent_confluo/web/index.html").read_text(encoding="utf-8")


def section(start, end):
    i = HTML.index(start)
    return HTML[i:HTML.index(end, i)]


class OverviewTests(unittest.TestCase):
    def test_layout_and_wiring(self):
        header = section('<section id="overview-card"', '<div id="main-chart"')
        self.assertIn('flex flex-wrap items-center justify-between gap-x-2 gap-y-1.5 mb-1.5 px-1', header)
        self.assertIn('id="main-title" class="l3 shrink-0 max-w-full truncate"', header)
        self.assertIn('flex flex-wrap items-center justify-end gap-1.5 ml-auto shrink-0 max-w-full', header)
        self.assertLess(header.index('id="ov-mid-slot"'), header.index('id="main-legend"'))
        self.assertLess(header.index('id="main-legend"'), header.index('data-zoom="main" class="zoom-btn shrink-0"'))
        self.assertIn('else if (mainChartChanged || headerChanged) {\n    scheduleFitArtMidSlots();', HTML)
        self.assertEqual(HTML.count("calcNiceAxisBounds(ST.kpi,"), 4)
        self.assertEqual(HTML.count("renderMainLegend(ttlLeg)"), 2)
        self.assertNotRegex(HTML, r"'(?:cache|waste)'\s*\?\s*(?:102|108)\b")
        self.assertEqual(HTML.count("window.addEventListener('scroll', hideAllFixedTips, { passive: true })"), 1)

    def run_js(self, code):
        if not shutil.which("node"):
            self.skipTest("Node required")
        js = ("const assert = require('node:assert/strict');\n"
              + section("const arrMax =", "function hidePetBubble")
              + section("function buildCallViewData(", "function fmtCallMetricVal(")
              + section("function placeFixedTip(", "function hideFixedTip(") + code)
        subprocess.run(["node"], input=js, text=True, encoding="utf-8", check=True)

    def test_sticker_union_and_wrap_recovery(self):
        self.run_js(section("function fitArtMidSlots()", "function syncDynamicArtSlots(") + """
const child = left => ({getBoundingClientRect:()=>({left,right:left+30,width:30})});
const slot = {children:[child(10),child(60)],style:{},querySelectorAll:()=>[],
  previousElementSibling:{offsetTop:0,offsetHeight:20},nextElementSibling:{offsetTop:0,offsetHeight:20},
  offsetTop:0,offsetHeight:20,clientWidth:93};
const document={querySelectorAll:()=>[slot]}, getComputedStyle=()=>({});
function check(display) { fitArtMidSlots(); assert.equal(slot.style.display,display); }
check('none');
slot.clientWidth=94;
check('');
slot.nextElementSibling.offsetTop=26;
check('none');
slot.nextElementSibling.offsetTop=0;
const img={complete:false,addEventListener(){}};
const scheduleFitArtMidSlots=()=>{};
slot.querySelectorAll=q=>q==='img'?[img]:[];
check('');
assert.equal(slot.style.visibility,'hidden');
img.complete=true;
check('');
assert.equal(slot.style.visibility,'');
""")

    def test_compact_titles_and_details(self):
        titles = section("const tpsSubTitles =", "const selModHarness =")
        self.assertNotIn('mr-1', titles)
        self.run_js("""
let ST;
function renderTitle(en, k, mode, sampled) {
  const L=(zh,eng)=>en?eng:zh, trDyn=x=>x, el={}, document={getElementById:()=>el};
  ST={kpi:k,mainGran:mode,tpsMetric:'otps'};
  const kpi={rawEst:true}, selMod=null, rngLabel='7d';
  const ser={unitNote:'Daily',callTimeline:{total:sampled?80:2,sampled,pts:[0,1].map(i=>[i,0,0,0,0,0,1,1,0,0,1,0])}};
  ST.pf='all'; ST.visMain={};
""" + titles + """
  return {...el,granSwitch};
}
const zh=renderTitle(false,'cache','call',true);
assert.equal(zh.textContent,'单次缓存命中率 (%) · 7d (2/80 次)');
assert.ok(zh.title.includes('按每次调用 · 保异常展示 2/80 次'));
assert.ok(zh.granSwitch.includes('>时间桶<') && zh.granSwitch.includes('>逐次<'));
assert.equal(renderTitle(true,'tok','call',false).textContent,'Per-Call Tokens · 7d (2 calls)');
assert.equal(renderTitle(true,'tps','bucket',false).textContent,'OTPS est. (tok/s) · 7d (Daily)');
assert.ok(renderTitle(true,'tps','call',true).title.includes('anomalies kept'));
""")

    def test_axis_ticks(self):
        self.run_js("""
const bounds = calcNiceAxisBounds;
for (const [ys,ttlCnt,minY] of [[[0,90],0,0],[[20],0,0],[[97],1,0],[[74],0,60],[[100],0,80]]) {
  assert.deepEqual(bounds('cache',ys,{ttlCnt}),{minY,maxY:100});
}
assert.deepEqual(bounds('waste',[0],{perCall:true}),{minY:0,maxY:100});
for(const v of [0,1,18,85,100]) {
  const {maxY}=bounds('waste',[v]);
  assert.ok(maxY>=v && maxY<=100 && maxY%4===0);
}
for(const k of ['tok','calls','cost','tps']) {
  assert.equal(bounds(k,[700,null]).maxY,800);
  assert.equal(bounds(k,[820]).maxY,1000);
}
assert.deepEqual([0,2.5,400,800].map(v=>fmtAxisY('tps',v)),['0','2.5','400','800']);
""")

    def test_platform_paths_and_estimates(self):
        self.run_js("""
const ST={pf:'all',visMain:{},kpi:'tps',tpsMetric:'otps'};
const raw=[[0,0],[1,50],[0,5],[1,55,4],[0,null],[1,60],[0,10],[1,65]];
const ser={callTimeline:{pfs:['A','B'],pts:raw.map(([pf,v,f],i)=>[i,pf,0,0,0,0,v,v,0,0,1,f])}};
const view=buildCallViewData(ser,{rawEst:true},null);
assert.deepEqual([...view.estPfs],['B']);
const svg=(pts,zoom=false)=>renderCallTimelineSvgCurves(pts,i=>i,v=>v,{a:'red',b:'blue'},
  {A:{colKey:'a'},B:{colKey:'b'}},'white',2,2,zoom);
const s=svg(view.pts);
const paths=s.match(/<path[^>]+>/g);
assert.equal(paths.length,3);
assert.ok(paths.some(p=>p.includes('stroke="red"') && p.includes('d="M0.0,0.0L2.0,5.0"') && !p.includes('dasharray')));
assert.ok(paths.some(p=>p.includes('stroke="blue"') && p.includes('d="M1.0,50.0L3.0,55.0M3.0,55.0L5.0,60.0"') && p.includes('dasharray="5 3"')));
assert.ok(paths.some(p=>p.includes('d="M5.0,60.0L7.0,65.0"') && !p.includes('dasharray')));
assert.equal((s.match(/cx="6.0"/g)||[]).length,1);
assert.ok(svg(view.pts,true).includes('dasharray="7 4"'));
assert.ok(svg(view.pts.filter(p=>p.pf==='B')).includes('dasharray'));
ST.kpi='cache';
assert.ok(!svg(view.pts).includes('dasharray'));
assert.equal(buildCallViewData(ser,{rawEst:true},null).estPfs.size,0);
const dense=Array.from({length:100},(_,i)=>({pf:'A',val:i===0||i===99?1:undefined}));
assert.equal(svg(dense).match(/<circle/g).length,2);
""")

    def test_tooltip_bounds(self):
        self.run_js("""
const window={innerWidth:400,innerHeight:300};
function top(y,h,above) {
  const el={style:{},offsetWidth:160,offsetHeight:h,classList:{add(){}}};
  placeFixedTip(el,{top:y,bottom:y+10,left:380,width:10},'',above);
  assert.equal(el.style.left,'230px');
  return parseInt(el.style.top);
}
assert.equal(top(20,80,true),38);
assert.equal(top(260,80,false),172);
assert.equal(top(100,200,true),90);
assert.equal(top(180,200,false),10);
assert.equal(top(150,320,true),10);
""")
