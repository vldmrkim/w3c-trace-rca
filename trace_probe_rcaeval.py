#!/usr/bin/env python3
"""Leakage-safe diagnostic for RCAEval trace/log evidence.

Reads only blind task metadata and telemetry files. It NEVER opens the
answers file or uses ground-truth labels. It reports whether a service that
has no log records (e.g. productcatalogservice) still has observable spans,
status codes, durations, or operation-level changes around injection time.
"""
from __future__ import annotations
import argparse, csv, json, math, statistics
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any


def rows_parquet(path: Path, preferred: list[str]):
    import pandas as pd
    import pyarrow.parquet as pq
    pf = pq.ParquetFile(path)
    have = set(pf.schema.names)
    cols = [c for c in preferred if c in have]
    if not cols:
        return [], []
    frame = pd.read_parquet(path, columns=cols)
    frame = frame.astype(object).where(frame.notna(), None)
    return frame.to_dict(orient="records"), cols


def epoch_ms(value: Any):
    if value is None:
        return None
    try:
        x = float(value)
    except (TypeError, ValueError):
        return None
    ax = abs(x)
    if ax >= 1e17: return x / 1e6   # ns -> ms
    if ax >= 1e14: return x / 1e3   # us -> ms
    if ax >= 1e11: return x        # ms
    return x * 1e3                 # seconds -> ms


def map_service(raw: Any, candidates: list[str]):
    if raw is None: return None
    s = str(raw).strip().lower()
    if not s: return None
    cset = {c.lower() for c in candidates}
    if s in cset: return s
    tail = s.replace('\\', '/').split('/')[-1]
    if tail in cset: return tail
    for suffix in ('-service', '_service', 'service'):
        if tail.endswith(suffix):
            t = tail[:-len(suffix)].rstrip('-_./')
            if t in cset: return t
    # Common Kubernetes/telemetry aliases; only map if target exists in task vocabulary.
    aliases = {
        'product-catalog': 'productcatalogservice',
        'product-catalog-service': 'productcatalogservice',
        'productcatalog': 'productcatalogservice',
        'productcatalogservice': 'productcatalogservice',
        'currency': 'currencyservice',
        'shipping': 'shippingservice',
        'recommendation': 'recommendationservice',
        'checkout': 'checkoutservice',
        'payment': 'paymentservice',
        'email': 'emailservice',
    }
    target = aliases.get(tail)
    return target if target in cset else None


def safe_stats(values):
    vals=[]
    for x in values:
        try:
            y=float(x)
            if math.isfinite(y): vals.append(y)
        except (TypeError, ValueError):
            pass
    if not vals: return {"n":0,"p50":None,"p95":None,"max":None}
    vals.sort()
    def q(p): return vals[min(len(vals)-1, max(0, int(math.ceil(p*len(vals))-1)))]
    return {"n":len(vals),"p50":round(q(.5),3),"p95":round(q(.95),3),"max":round(vals[-1],3)}


def process_case(case_dir: Path):
    task = json.loads((case_dir/'task.json').read_text(encoding='utf-8'))
    case_id=task.get('case_id',case_dir.name)
    inject_s=float(task['inject_time']); inj_ms=inject_s*1000
    win=task.get('standard_window',{})
    start_s=float(win.get('start',inject_s-600)); end_s=float(win.get('end',inject_s+600))
    start_ms=start_s*1000; end_ms=end_s*1000
    candidates=[str(x).strip().lower() for x in task.get('candidate_services',[]) if str(x).strip()]
    files=task.get('files',{})
    trace_path=case_dir/files.get('traces','traces.parquet')
    if not trace_path.exists():
        # handle legacy CSV task naming
        trace_path=case_dir/'traces.parquet'
    log_path=case_dir/files.get('logs','logs.parquet')
    if not log_path.exists(): log_path=case_dir/'logs.parquet'

    tr_rows, tr_cols=rows_parquet(trace_path,['serviceName','service_name','service','startTimeMillis','startTime','timestamp','time','duration','statusCode','status_code','operationName','operation_name','methodName','method_name','traceID','traceId','spanID','parentSpanID']) if trace_path.exists() else ([],[])
    tcol=next((c for c in ['startTimeMillis','startTime','timestamp','time'] if c in tr_cols),None)
    scol=next((c for c in ['serviceName','service_name','service'] if c in tr_cols),None)
    dcol=next((c for c in ['duration','duration_ms','durationMillis'] if c in tr_cols),None)
    stcol=next((c for c in ['statusCode','status_code'] if c in tr_cols),None)
    opcol=next((c for c in ['operationName','operation_name','methodName','method_name'] if c in tr_cols),None)
    acc=defaultdict(lambda:{'pre_n':0,'post_n':0,'pre_dur':[],'post_dur':[],'pre_status':Counter(),'post_status':Counter(),'post_ops':Counter()})
    raw_trace_services=Counter(); mapped_trace_services=Counter(); unknown_trace_services=Counter()
    for r in tr_rows:
        raw=r.get(scol) if scol else None
        raw_trace_services[str(raw)] += 1
        svc=map_service(raw,candidates)
        if svc is None:
            unknown_trace_services[str(raw)] += 1
            continue
        mapped_trace_services[svc] += 1
        t=epoch_ms(r.get(tcol)) if tcol else None
        if t is None or t < start_ms or t > end_ms: continue
        phase='pre' if t < inj_ms else 'post'
        a=acc[svc]
        a[phase+'_n'] += 1
        if dcol and r.get(dcol) is not None: a[phase+'_dur'].append(r[dcol])
        if stcol and r.get(stcol) is not None: a[phase+'_status'][str(r[stcol])] += 1
        if phase=='post' and opcol and r.get(opcol): a['post_ops'][str(r[opcol])] += 1

    log_rows, log_cols=rows_parquet(log_path,['container_name','container','service','serviceName','servicename','timestamp','message']) if log_path.exists() else ([],[])
    lsvc=next((c for c in ['container_name','container','service','serviceName','servicename'] if c in log_cols),None)
    raw_log_services=Counter(str(r.get(lsvc)) for r in log_rows) if lsvc else Counter()
    mapped_log_services=Counter()
    unknown_log_services=Counter()
    for raw,n in raw_log_services.items():
        svc=map_service(raw,candidates)
        (mapped_log_services if svc else unknown_log_services)[svc or raw]+=n

    rows=[]
    for svc in candidates:
        a=acc[svc]
        pre_n=a['pre_n']; post_n=a['post_n']
        # Expose raw unit and ratios; do not infer duration units in this diagnostic.
        dur_pre=safe_stats(a['pre_dur']); dur_post=safe_stats(a['post_dur'])
        rows.append({
            'case_id':case_id,'service':svc,
            'trace_pre_spans':pre_n,'trace_post_spans':post_n,
            'trace_span_rate_ratio_post_pre':round((post_n+1)/(pre_n+1),4),
            'duration_pre_raw':dur_pre,'duration_post_raw':dur_post,
            'status_pre':dict(a['pre_status'].most_common(8)),
            'status_post':dict(a['post_status'].most_common(8)),
            'post_operations':dict(a['post_ops'].most_common(5)),
            'log_rows_raw_name':mapped_log_services.get(svc,0),
        })
    summary={
        'case_id':case_id,'inject_time':inject_s,'trace_rows_read':len(tr_rows),'trace_columns':tr_cols,
        'trace_time_column_used':tcol,'trace_service_column_used':scol,'trace_duration_column_used':dcol,
        'trace_status_column_used':stcol,'log_rows_read':len(log_rows),'log_service_column_used':lsvc,
        'raw_log_service_names':dict(raw_log_services.most_common()),
        'unknown_log_service_names':dict(unknown_log_services.most_common()),
        'raw_trace_service_names':dict(raw_trace_services.most_common()),
        'unknown_trace_service_names':dict(unknown_trace_services.most_common()),
        'service_rows':rows,
    }
    return summary


def main():
    ap=argparse.ArgumentParser()
    ap.add_argument('--tasks',type=Path,required=True)
    ap.add_argument('--cases',type=int,default=3,help='Number of first cases to inspect; 0 means all.')
    ap.add_argument('--out',type=Path,default=Path('trace_evidence_probe.json'))
    args=ap.parse_args()
    case_dirs=sorted((args.tasks/'cases').glob('*/task.json'))
    if not case_dirs:
        raise SystemExit(f'No case task.json files found under {args.tasks / "cases"}')
    if args.cases>0: case_dirs=case_dirs[:args.cases]
    all_results=[]
    for tf in case_dirs:
        result=process_case(tf.parent)
        all_results.append(result)
        print(f"\n{result['case_id']}: trace_rows={result['trace_rows_read']} log_rows={result['log_rows_read']}")
        print('raw log service names:', result['raw_log_service_names'])
        for x in result['service_rows']:
            if x['service'] in {'productcatalogservice','currencyservice','emailservice','checkoutservice','recommendationservice','shippingservice'}:
                print(f"  {x['service']:<25} logs={x['log_rows_raw_name']:>6} spans pre/post={x['trace_pre_spans']:>7}/{x['trace_post_spans']:<7} ratio={x['trace_span_rate_ratio_post_pre']:<7} status_post={x['status_post']} dur_p95_pre/post={x['duration_pre_raw']['p95']}/{x['duration_post_raw']['p95']}")
    payload={'note':'Blind telemetry diagnostic only; no answers or ground-truth labels were read. Duration values are reported in source units.','n_cases':len(all_results),'cases':all_results}
    args.out.write_text(json.dumps(payload,ensure_ascii=False,indent=2),encoding='utf-8')
    print(f"\nWrote: {args.out}")

if __name__=='__main__': main()
