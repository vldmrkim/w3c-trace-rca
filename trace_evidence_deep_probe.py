#!/usr/bin/env python3
"""Leakage-safe deep trace telemetry diagnostic for RCAEval blind tasks.

Reads only each blind task's task.json metadata and traces parquet/csv.
Does not open answers/ground-truth files and does not generate RCA predictions.
Compares pre/post injection spans per service and operation, with traffic-normalised
volume and tail-latency indicators. Duration values stay in their source unit.
"""
from __future__ import annotations
import argparse
import csv
import json
import math
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any


def as_float(x: Any):
    try:
        if x is None or x == "": return None
        y=float(x)
        return y if math.isfinite(y) else None
    except (TypeError, ValueError):
        return None


def epoch_ms(x: Any):
    y=as_float(x)
    if y is None: return None
    a=abs(y)
    if a >= 1e17: return y/1e6
    if a >= 1e14: return y/1e3
    if a >= 1e11: return y
    return y*1e3


def map_service(raw: Any, candidates: list[str]):
    if raw is None: return None
    s=str(raw).strip().lower()
    cset={c.lower() for c in candidates}
    if s in cset: return s
    tail=s.replace('\\','/').split('/')[-1]
    if tail in cset: return tail
    for suffix in ('-service','_service','service'):
        if tail.endswith(suffix):
            t=tail[:-len(suffix)].rstrip('-_./')
            if t in cset: return t
    aliases={
        'productcatalogservice':'productcatalogservice',
        'productcatalog':'productcatalogservice',
        'product-catalog':'productcatalogservice',
        'product-catalog-service':'productcatalogservice',
        'frontendservice':'frontend',
        'frontend':'frontend',
        'currencyservice':'currencyservice',
        'emailservice':'emailservice',
        'recommendationservice':'recommendationservice',
        'checkoutservice':'checkoutservice',
        'paymentservice':'paymentservice',
        'shippingservice':'shippingservice',
        'cartservice':'cartservice',
        'adservice':'adservice',
    }
    t=aliases.get(tail)
    return t if t in cset else None


def read_table(path: Path):
    if not path.exists(): return [], []
    if path.suffix.lower()=='.parquet':
        import pandas as pd
        frame=pd.read_parquet(path)
        cols=list(frame.columns)
        frame=frame.astype(object).where(frame.notna(), None)
        return frame.to_dict(orient='records'), cols
    with path.open('r',encoding='utf-8-sig',newline='') as f:
        rows=list(csv.DictReader(f))
    return rows, (list(rows[0]) if rows else [])


def quantile(values, p):
    vals=sorted(x for x in values if x is not None and math.isfinite(float(x)))
    if not vals: return None
    # Linear interpolation is stable for tail quantiles and avoids a max-only statistic.
    pos=(len(vals)-1)*p
    lo=int(math.floor(pos)); hi=int(math.ceil(pos))
    if lo==hi: return float(vals[lo])
    return float(vals[lo]+(vals[hi]-vals[lo])*(pos-lo))


def safe_ratio(a,b):
    if a is None or b is None or b==0: return None
    return a/b


def process_case(case_dir: Path, min_operation_spans: int):
    task=json.loads((case_dir/'task.json').read_text(encoding='utf-8'))
    case_id=task.get('case_id',case_dir.name)
    inj_s=float(task['inject_time']); inj_ms=inj_s*1000
    win=task.get('standard_window',{})
    start_s=float(win.get('start',inj_s-600)); end_s=float(win.get('end',inj_s+600))
    start_ms=start_s*1000; end_ms=end_s*1000
    # Compare equal-length windows on each side of injection to reduce exposure-time bias.
    pre_start=max(start_ms, inj_ms-(end_ms-inj_ms))
    pre_end=inj_ms
    post_start=inj_ms
    post_end=min(end_ms, inj_ms+(inj_ms-pre_start))
    candidates=[str(x).strip().lower() for x in task.get('candidate_services',[]) if str(x).strip()]
    files=task.get('files',{})
    trace_path=case_dir/files.get('traces','traces.parquet')
    if not trace_path.exists(): trace_path=case_dir/'traces.parquet'
    rows,cols=read_table(trace_path)
    low={str(c).lower():c for c in cols}
    svc_col=next((low[k] for k in ('servicename','service_name','service') if k in low),None)
    time_col=next((low[k] for k in ('starttimemillis','starttime','timestamp','time') if k in low),None)
    dur_col=next((low[k] for k in ('duration','duration_us','duration_ms','durationmillis') if k in low),None)
    status_col=next((low[k] for k in ('statuscode','status_code') if k in low),None)
    op_col=next((low[k] for k in ('operationname','operation_name','methodname','method_name') if k in low),None)
    if not svc_col or not time_col or not dur_col:
        raise ValueError(f'{case_id}: required trace columns missing: {cols}')

    # service -> phase -> raw duration list; service -> operation -> phase -> durations
    svc_phase=defaultdict(lambda:{'pre':[],'post':[]})
    op_phase=defaultdict(lambda:{'pre':[],'post':[]})
    svc_status=defaultdict(lambda:{'pre':Counter(),'post':Counter()})
    svc_counts=Counter(); global_counts=Counter(); raw_services=Counter(); unmapped=Counter()
    for r in rows:
        raw=str(r.get(svc_col) or '')
        raw_services[raw]+=1
        svc=map_service(raw,candidates)
        if svc is None:
            unmapped[raw]+=1
            continue
        ts=epoch_ms(r.get(time_col))
        if ts is None or ts<pre_start or ts>post_end: continue
        phase='pre' if ts<inj_ms else 'post'
        global_counts[phase]+=1; svc_counts[(svc,phase)]+=1
        d=as_float(r.get(dur_col))
        if d is not None and d>=0:
            svc_phase[svc][phase].append(d)
            op=str(r.get(op_col) or '<unknown>') if op_col else '<unknown>'
            op_phase[(svc,op)][phase].append(d)
        if status_col:
            status=str(r.get(status_col) if r.get(status_col) is not None else '<null>')
            svc_status[svc][phase][status]+=1

    global_rate=(global_counts['post']+0.5)/(global_counts['pre']+0.5)
    outputs=[]
    for svc in candidates:
        pre=svc_phase[svc]['pre']; post=svc_phase[svc]['post']
        pre_n=svc_counts[(svc,'pre')]; post_n=svc_counts[(svc,'post')]
        raw_rate=(post_n+0.5)/(pre_n+0.5)
        rel_rate=raw_rate/global_rate if global_rate else None
        # Operation-stratified tail changes. Require enough samples in BOTH phases.
        op_rows=[]
        for (s,op), phases in op_phase.items():
            if s!=svc: continue
            a=phases['pre']; b=phases['post']
            if len(a)<min_operation_spans or len(b)<min_operation_spans: continue
            q95a=quantile(a,.95); q99a=quantile(a,.99); q999a=quantile(a,.999)
            q95b=quantile(b,.95); q99b=quantile(b,.99); q999b=quantile(b,.999)
            exceed=sum(x>q99a for x in b)/len(b) if q99a is not None else None
            op_rows.append({
                'operation':op,'pre_n':len(a),'post_n':len(b),
                'p95_ratio':safe_ratio(q95b,q95a),
                'p99_ratio':safe_ratio(q99b,q99a),
                'p999_ratio':safe_ratio(q999b,q999a),
                'post_fraction_above_pre_p99':exceed,
                'pre_p99':q99a,'post_p99':q99b,
            })
        valid=[x for x in op_rows if x['p99_ratio'] is not None]
        p99_ratios=[x['p99_ratio'] for x in valid]
        exceed_vals=[x['post_fraction_above_pre_p99'] for x in valid if x['post_fraction_above_pre_p99'] is not None]
        status_pre=sum(svc_status[svc]['pre'].values()); status_post=sum(svc_status[svc]['post'].values())
        err_pre=sum(v for k,v in svc_status[svc]['pre'].items() if k not in ('0','0.0','OK','ok','SUCCESS','success','<null>'))
        err_post=sum(v for k,v in svc_status[svc]['post'].items() if k not in ('0','0.0','OK','ok','SUCCESS','success','<null>'))
        outputs.append({
            'service':svc,
            'trace_pre_spans':pre_n,'trace_post_spans':post_n,
            'raw_span_rate_ratio_post_pre':round(raw_rate,6),
            'global_span_rate_ratio_post_pre':round(global_rate,6),
            'relative_span_rate_ratio':round(rel_rate,6) if rel_rate is not None else None,
            'duration_pre_source_units':{'n':len(pre),'p50':quantile(pre,.5),'p95':quantile(pre,.95),'p99':quantile(pre,.99),'p999':quantile(pre,.999),'max':max(pre) if pre else None},
            'duration_post_source_units':{'n':len(post),'p50':quantile(post,.5),'p95':quantile(post,.95),'p99':quantile(post,.99),'p999':quantile(post,.999),'max':max(post) if post else None},
            'operation_count_compared':len(valid),
            'median_operation_p99_ratio':quantile(p99_ratios,.5),
            'median_operation_p95_ratio':quantile([x['p95_ratio'] for x in valid if x['p95_ratio'] is not None],.5),
            'mean_post_fraction_above_pre_p99':sum(exceed_vals)/len(exceed_vals) if exceed_vals else None,
            'status_pre':dict(svc_status[svc]['pre']),'status_post':dict(svc_status[svc]['post']),
            'nonzero_status_rate_pre':err_pre/status_pre if status_pre else None,
            'nonzero_status_rate_post':err_post/status_post if status_post else None,
            'top_operation_changes':sorted(op_rows,key=lambda x:(x['p99_ratio'] or 0),reverse=True)[:5],
        })
    # Independent diagnostic rankings only; do NOT combine into an algorithmic score here.
    by_tail=sorted(outputs,key=lambda x:(-(x['median_operation_p99_ratio'] or 0),x['service']))
    by_exceed=sorted(outputs,key=lambda x:(-(x['mean_post_fraction_above_pre_p99'] or 0),x['service']))
    by_relative_volume=sorted(outputs,key=lambda x:(x['relative_span_rate_ratio'] if x['relative_span_rate_ratio'] is not None else 999,x['service']))
    return {
        'case_id':case_id,'inject_time':inj_s,
        'note':'Blind telemetry only; no answers or ground-truth labels read. Duration values remain in source units. Rankings are separate diagnostic views, not a fused RCA score.',
        'trace_rows':len(rows),'trace_service_column':svc_col,'trace_time_column':time_col,'duration_column':dur_col,'status_column':status_col,'operation_column':op_col,
        'window_seconds':{'pre':(pre_end-pre_start)/1000,'post':(post_end-post_start)/1000},
        'raw_trace_services':dict(raw_services.most_common()),'unmapped_trace_services':dict(unmapped.most_common()),
        'global_span_rate_ratio_post_pre':round(global_rate,6),
        'services':outputs,
        'diagnostic_rankings':{
            'largest_operation_p99_increase':[x['service'] for x in by_tail],
            'highest_fraction_above_baseline_p99':[x['service'] for x in by_exceed],
            'largest_relative_span_rate_drop':[x['service'] for x in by_relative_volume],
        }
    }


def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--tasks',type=Path,required=True)
    ap.add_argument('--cases',type=int,default=0,help='Number of first cases; 0 means all 90')
    ap.add_argument('--min-operation-spans',type=int,default=20)
    ap.add_argument('--out',type=Path,default=Path('trace_evidence_deep_probe.json'))
    a=ap.parse_args()
    case_dirs=sorted((a.tasks/'cases').glob('*/task.json'))
    if not case_dirs: raise SystemExit(f'No task.json under {a.tasks}/cases')
    if a.cases>0: case_dirs=case_dirs[:a.cases]
    results=[]
    for tf in case_dirs:
        r=process_case(tf.parent,a.min_operation_spans); results.append(r)
        print(f"\n{r['case_id']} | spans={r['trace_rows']} | global post/pre={r['global_span_rate_ratio_post_pre']}")
        print('  top p99 shift:', ', '.join(r['diagnostic_rankings']['largest_operation_p99_increase'][:5]))
        print('  highest post > pre-p99:', ', '.join(r['diagnostic_rankings']['highest_fraction_above_baseline_p99'][:5]))
        print('  largest relative volume drop:', ', '.join(r['diagnostic_rankings']['largest_relative_span_rate_drop'][:5]))
        for s in r['services']:
            if s['service']=='productcatalogservice':
                print('  productcatalogservice:', json.dumps({k:s[k] for k in ('trace_pre_spans','trace_post_spans','relative_span_rate_ratio','median_operation_p99_ratio','mean_post_fraction_above_pre_p99','nonzero_status_rate_post')},ensure_ascii=False))
    payload={'n_cases':len(results),'method':'pre/post operation-stratified trace feature diagnostic','answers_read':False,'cases':results}
    a.out.write_text(json.dumps(payload,ensure_ascii=False,indent=2),encoding='utf-8')
    # Compact CSV to help inspect productcatalogservice quickly.
    csv_path=a.out.with_suffix('.productcatalog.csv')
    with csv_path.open('w',encoding='utf-8-sig',newline='') as f:
        fields=['case_id','trace_pre_spans','trace_post_spans','relative_span_rate_ratio','median_operation_p99_ratio','mean_post_fraction_above_pre_p99','nonzero_status_rate_post']
        w=csv.DictWriter(f,fieldnames=['case_id']+fields[1:]); w.writeheader()
        for c in results:
            s=next((x for x in c['services'] if x['service']=='productcatalogservice'),{})
            w.writerow({'case_id':c['case_id'],**{k:s.get(k) for k in fields[1:]}})
    print(f"\nWrote: {a.out}\nWrote: {csv_path}")

if __name__=='__main__': main()
