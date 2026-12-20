"""Read-only inspection dashboard for automated Data Migration evidence."""
from __future__ import annotations

import argparse
from pathlib import Path

from flask import Flask, Response, abort, jsonify, render_template_string, send_file

from .service import GovernanceRun


PAGE = r"""<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Data Migration Evidence Dashboard</title><style>
:root{--ink:#17212b;--muted:#586674;--navy:#102b46;--blue:#0571bb;--line:#d8e2ea;--paper:#f4f8fb;--card:#fff;--ok:#176b3a;--warn:#8a5b00;--bad:#a62d2d}*{box-sizing:border-box}body{margin:0;background:var(--paper);color:var(--ink);font:14px/1.45 Inter,system-ui,sans-serif}.shell{max-width:1500px;margin:auto;padding:22px}.hero{padding:26px 30px;border-radius:14px;background:linear-gradient(118deg,#102b46,#075386);color:#fff;margin-bottom:18px}.hero h1{margin:0;font-size:27px}.hero p{margin:6px 0 0;color:#d9eaf7}.toolbar,.row{display:flex;align-items:center;justify-content:space-between;gap:12px}.toolbar{margin-bottom:16px}.toolbar button,.tab{border:0;border-radius:6px;padding:8px 11px;background:var(--blue);color:#fff;font-weight:750;cursor:pointer}.layout{display:grid;grid-template-columns:325px minmax(0,1fr);gap:18px}.panel{background:var(--card);border:1px solid var(--line);border-radius:10px;padding:17px}.panel h2{font-size:18px;margin:0 0 12px}.run{width:100%;text-align:left;border:1px solid var(--line);background:#fff;padding:11px;border-radius:8px;margin-bottom:8px;cursor:pointer}.run.active,.run:hover{outline:2px solid #cde9ff;border-color:var(--blue)}.run small{display:block;color:var(--muted)}.badge{display:inline-block;padding:4px 7px;border-radius:999px;font-size:11px;font-weight:800;background:#e7eef3;color:#425464}.AUTOMATED_INSPECTION,.EXECUTED,.PASSED{background:#e4f5e8;color:var(--ok)}.FAILED{background:#fde7e7;color:var(--bad)}.NOT_EXECUTED,.NOT_VALIDATED{background:#fff1cf;color:var(--warn)}.context{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:9px}.kv,.metric{padding:10px;border-radius:7px;background:#f7f9fb;border:1px solid var(--line)}.kv span,.metric span{display:block;font-size:11px;color:var(--muted)}.kv strong{word-break:break-word}.lifecycle{display:flex;gap:5px;flex-wrap:wrap;margin:18px 0}.step{padding:7px 9px;border-radius:999px;background:#e8eef2;font-weight:700;color:#52606d}.step.done{background:#e4f5e8;color:var(--ok)}.tabs{display:flex;gap:6px;overflow:auto;border-bottom:1px solid var(--line);margin:20px 0 14px}.tab{background:transparent;color:#344556;border-radius:7px 7px 0 0;white-space:nowrap}.tab.active{background:#e8f4ff;color:#07538b}.view{display:none}.view.active{display:block}.grid2,.comparison{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:14px}.graph{border:1px solid var(--line);border-radius:9px;padding:12px;overflow:auto;background:#fafcff}.edge{display:grid;grid-template-columns:minmax(120px,1fr) 34px minmax(120px,1fr);gap:7px;align-items:center;margin:8px 0}.node{padding:8px;border:1px solid #bdd3e6;border-radius:6px;background:#fff;font-family:ui-monospace,monospace}.arrow{text-align:center;color:var(--blue);font-weight:900}.barline{display:grid;grid-template-columns:minmax(140px,1fr) 3fr 65px;gap:8px;align-items:center;margin:7px 0}.bar{height:12px;background:#e4ebf1;border-radius:999px;overflow:hidden}.bar i{display:block;height:100%;background:#167abe}.sample{max-height:340px;overflow:auto}table{width:100%;border-collapse:collapse;font-size:12px}th,td{border-bottom:1px solid var(--line);text-align:left;padding:6px;vertical-align:top}th{background:#f0f5f9}pre{white-space:pre-wrap;overflow-wrap:anywhere;font-size:12px;max-height:380px;overflow:auto}.notice{padding:10px;background:#e8f4ff;color:#07538b;border-radius:7px;font-weight:750}.muted{color:var(--muted)}.error{padding:9px;background:#fde7e7;color:#822020;border-radius:6px}@media(max-width:1000px){.layout{grid-template-columns:1fr}.context{grid-template-columns:repeat(2,1fr)}}@media(max-width:620px){.shell{padding:10px}.context,.grid2,.comparison{grid-template-columns:1fr}}
</style></head><body><main class="shell"><header class="hero"><h1>Data Migration Evidence & Validation Dashboard</h1><p>Source → profile → analysis → mapping/plan → transformation → execution → validation → traceability.</p></header><div class="toolbar"><p class="muted">Read-only inspection portal. The Data Migration experiment executes automatically; this dashboard does not collect human approval decisions.</p><button onclick="loadRuns()">Refresh runs</button></div><div class="layout"><aside class="panel"><h2>Migration runs</h2><div id="runs">Loading persisted runs…</div></aside><section class="panel"><div id="detail"><h2>Select a migration run</h2><p class="muted">Open a completed or in-progress automated evidence run to inspect its recorded artefacts.</p></div></section></div></main><script>
let currentRun=null,currentDetail=null;const q=s=>document.querySelector(s),esc=v=>String(v??'—').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));const pretty=v=>esc(JSON.stringify(v??{},null,2));const status=v=>`<span class="badge ${esc(v)}">${esc(String(v??'—').replaceAll('_',' '))}</span>`;const noData=v=>v===null||v===undefined||v===''?'Not recorded':v;async function api(url){const r=await fetch(url),d=await r.json().catch(()=>({message:r.statusText}));if(!r.ok)throw new Error(d.message||r.statusText);return d}async function loadRuns(){try{const runs=await api('/api/runs');q('#runs').innerHTML=runs.length?runs.map(r=>`<button class="run ${r.run_id===currentRun?'active':''}" onclick="loadRun('${esc(r.run_id)}')"><strong>${esc(r.source_system)} → ${esc(r.target_platform)}</strong><small>${esc(r.source_dataset)} · ${esc(r.run_id)}</small>${status(r.governance_status)}</button>`).join(''):'<p class="muted">No persisted automated evidence runs were found.</p>'}catch(e){q('#runs').innerHTML=`<div class="error">${esc(e.message)}</div>`}}async function loadRun(id){try{currentRun=id;currentDetail=await api(`/api/runs/${encodeURIComponent(id)}`);history.replaceState({},'',`/runs/${encodeURIComponent(id)}`);render();loadRuns()}catch(e){q('#detail').innerHTML=`<div class="error">${esc(e.message)}</div>`}}function kv(k,v){return `<div class="kv"><span>${esc(k)}</span><strong>${esc(typeof v==='object'?JSON.stringify(v):noData(v))}</strong></div>`}function activeTab(name){document.querySelectorAll('.tab').forEach(x=>x.classList.toggle('active',x.dataset.tab===name));document.querySelectorAll('.view').forEach(x=>x.classList.toggle('active',x.id===`view-${name}`))}function table(value){if(!value||typeof value!=='object')return '<p class="muted">No actual bounded sample was persisted for this run.</p>';if(Array.isArray(value)){if(!value.length)return '<p class="muted">No sampled records were persisted.</p>';const keys=[...new Set(value.flatMap(x=>Object.keys(x||{})))].slice(0,16);return `<table><thead><tr>${keys.map(k=>`<th>${esc(k)}</th>`).join('')}</tr></thead><tbody>${value.slice(0,100).map(row=>`<tr>${keys.map(k=>`<td>${esc(typeof row?.[k]==='object'?JSON.stringify(row[k]):row?.[k]??'')}</td>`).join('')}</tr>`).join('')}</tbody></table>`}return `<pre>${pretty(value)}</pre>`}function graph(recs){return `<div class="graph">${recs.map(r=>`<div class="edge"><span class="node">${esc(r.source_entity)}.${esc(r.source_field)}</span><span class="arrow">→</span><span class="node">${esc(r.proposed_target_field)}</span></div>`).join('')||'<p class="muted">No mappings recorded.</p>'}</div>`}function confidence(recs){return [...recs].sort((a,b)=>(b.confidence_score??-1)-(a.confidence_score??-1)).map(r=>{let n=Number(r.confidence_score),ok=Number.isFinite(n);return `<div class="barline"><span>${esc(r.source_field)} → ${esc(r.proposed_target_field)}</span><div class="bar"><i style="width:${ok?Math.max(0,Math.min(100,n<=1?n*100:n)):0}%"></i></div><strong>${ok?esc(n):'Not recorded'}</strong></div>`}).join('')||'<p class="muted">No confidence/similarity values were recorded.</p>'}function lifecycle(c){let done=c.execution_status==='EXECUTED'||c.execution_status==='FAILED',validated=c.validation_status==='PASSED'||c.validation_status==='FAILED';let steps=[['Source',true],['Profile',true],['Analysis',true],['Mapping / Plan',true],['Transform',done],['Execute',done],['Validate',validated]];return `<div class="lifecycle">${steps.map(([n,on])=>`<span class="step ${on?'done':''}">${on?'✓':'○'} ${n}</span>`).join('')}</div>`}function trace(detail){let links=detail.traceability||[],kinds=['SOURCE','PROFILE','ANALYSIS','RECOMMENDATION','PLAN','TRANSFORM','EXECUTION','VALIDATION'];return `<div class="graph">${kinds.map((k,i)=>`<span class="node">${k}</span>${i<kinds.length-1?'<span class="arrow">→</span>':''}`).join('')}</div><h4>Persisted traceability links</h4><pre>${pretty(links)}</pre>`}function render(){let d=currentDetail,c=d.context,recs=d.recommendations||[],a=d.artifacts||{},l1=a.level1_metrics||{},l2=a.level2_metrics||{},executed=c.execution_status==='EXECUTED';q('#detail').innerHTML=`<div class="row"><div><h2>Migration Run: <code>${esc(c.run_id)}</code></h2><p class="muted">${esc(c.migration_type)} · automated inspection mode</p></div><div>${status(c.governance_status)} ${status(c.execution_status)} ${status(c.validation_status)}</div></div><div class="context">${kv('Source system',c.source_system)}${kv('Source dataset',c.source_dataset)}${kv('Target platform',c.target_platform)}${kv('Analytical configuration',c.analytical_configuration)}${kv('Dataset/version',c.dataset_version)}${kv('Source fingerprint/revision',c.source_revision)}${kv('Workflow',c.workflow_status)}${kv('Execution',c.execution_status)}${kv('Validation',c.validation_status)}</div>${lifecycle(c)}<div class="tabs">${[['overview','Overview'],['source','Legacy / Source'],['profile','Profile / Analysis'],['mapping','Mapping & Confidence'],['flow','Transformation'],['results','Results & Validation'],['trace','Evidence & Traceability']].map(([id,label])=>`<button class="tab ${id==='overview'?'active':''}" data-tab="${id}" onclick="activeTab('${id}')">${label}</button>`).join('')}</div><section class="view active" id="view-overview"><div class="grid2"><div class="metric"><span>Level 1 — Operationalisation</span><strong>${esc(c.workflow_status)}</strong><pre>${pretty(l1)}</pre></div><div class="metric"><span>Level 2 — Correctness / effectiveness</span><strong>${executed?'Actual execution recorded':'Not recorded yet'}</strong><pre>${pretty(l2)}</pre></div></div></section><section class="view" id="view-source"><h3>Legacy / Source Data</h3><p class="muted">Bounded persisted source samples only; the dashboard does not load full datasets into the browser.</p><div class="sample">${table(a.source_sample||a.source_profile?.representative_rows||a.source_profile?.sample_documents||a.source_profile?.field_samples)}</div></section><section class="view" id="view-profile"><div class="grid2"><div><h3>Data profile</h3><pre>${pretty(a.source_profile)}</pre></div><div><h3>Analysis results</h3><pre>${pretty(a.analysis_results)}</pre></div></div></section><section class="view" id="view-mapping"><h3>Source → Target Mapping</h3>${graph(recs)}<h3>Confidence / Similarity</h3><p class="muted">Similarity is advisory and is never represented as correctness accuracy.</p>${confidence(recs)}<h3>Alternatives and analytical evidence</h3><pre>${pretty(recs.map(r=>({source:r.source_field,target:r.proposed_target_field,alternatives:r.alternative_candidates,profiling:r.supporting_profiling_evidence,analysis:r.supporting_analysis_evidence})))}</pre></section><section class="view" id="view-flow"><h3>Transformation / Data-flow</h3>${graph(recs)}<pre>${pretty(a.transformation_records)}</pre></section><section class="view" id="view-results"><h3>Source vs Transformed / Target</h3><div class="comparison"><div><h4>Legacy / Source</h4><div class="sample">${table(a.source_sample||a.source_profile?.representative_rows||a.source_profile?.sample_documents)}</div></div><div><h4>Transformed / Target</h4><div class="sample">${table(a.target_sample||a.execution_results?.target_sample)}</div></div></div><h3>Actual stored validation and Level 2 evidence</h3><pre>${pretty({validation:a.validation_results,level2:l2,execution:a.execution_results})}</pre></section><section class="view" id="view-trace"><h3>Evidence / Traceability</h3>${trace(d)}</section>`}async function boot(){await loadRuns();let m=location.pathname.match(/^\/runs\/([^/]+)$/);if(m)loadRun(decodeURIComponent(m[1]));}boot();
</script></body></html>"""


def _scan_run_directories(root: Path) -> list[Path]:
    if not root.exists():
        return []
    runs = [path.parent for path in root.rglob("run_metadata.json")]
    return sorted({path.resolve() for path in runs}, key=lambda path: path.stat().st_mtime, reverse=True)


def _find_run(root: Path, run_id: str) -> GovernanceRun:
    for directory in _scan_run_directories(root):
        run = GovernanceRun.load(directory)
        if run.run_id == run_id:
            return run
    abort(404, description="Migration run was not found in the configured evidence root.")


def create_app(evidence_root: str | Path) -> Flask:
    root = Path(evidence_root).resolve()
    app = Flask(__name__)

    @app.get("/")
    @app.get("/runs/<run_id>")
    def index(run_id: str | None = None) -> str:
        return render_template_string(PAGE)

    @app.get("/api/health")
    def health() -> Response:
        return jsonify({"status": "ok", "mode": "automated_inspection", "evidence_root": str(root)})

    @app.get("/api/runs")
    def runs() -> Response:
        return jsonify([run.context() for directory in _scan_run_directories(root) if (run := GovernanceRun.load(directory)).context().get("run_id")])

    @app.get("/api/runs/<run_id>")
    def run_detail(run_id: str) -> Response:
        return jsonify(_find_run(root, run_id).detail())

    @app.get("/api/runs/<run_id>/exports/<artifact>")
    def export(run_id: str, artifact: str):
        if artifact not in {"traceability_links.json", "recommendations.json", "migration_plan.json", "review_plan_for_execution.json", "transformation_records.json", "execution_results.json", "validation_results.json", "level1_metrics.json", "level2_metrics.json"}:
            abort(404, description="Unsupported evidence export.")
        path = (_find_run(root, run_id).run_directory / artifact).resolve()
        if root not in path.parents or not path.exists():
            abort(404, description="Requested evidence export was not found.")
        return send_file(path, as_attachment=True, download_name=artifact)

    @app.errorhandler(404)
    @app.errorhandler(400)
    def client_error(error):
        return jsonify({"message": getattr(error, "description", str(error))}), getattr(error, "code", 400)

    return app


def main() -> None:
    parser = argparse.ArgumentParser(description="Start the read-only Data Migration evidence inspection dashboard.")
    parser.add_argument("--evidence-root", required=True)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8088)
    args = parser.parse_args()
    create_app(args.evidence_root).run(host=args.host, port=args.port, debug=False)


if __name__ == "__main__":
    main()
