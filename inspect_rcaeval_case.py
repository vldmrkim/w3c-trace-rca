#!/usr/bin/env python3
"""Inspect RCAEval Parquet schema/timestamps for adapter debugging."""
from __future__ import annotations
import argparse
import json
import re
from pathlib import Path
import pandas as pd

ERROR_RE = re.compile(
    r"\b(error|err|critical|fatal|severe|exception|traceback|panic|crash)\b"
    r"|\b(failed|failure|timeout|timed out|refused|unavailable|connection reset)\b",
    re.I,
)

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--tasks', type=Path, default=Path('agent_tasks/re2-ob'))
    ap.add_argument('--cases', type=int, default=3)
    args = ap.parse_args()
    case_dirs = sorted(p for p in (args.tasks / 'cases').iterdir() if p.is_dir())[:args.cases]
    if not case_dirs:
        raise SystemExit(f'No cases found under {args.tasks / "cases"}')
    for case_dir in case_dirs:
        task = json.loads((case_dir / 'task.json').read_text(encoding='utf-8'))
        inject = float(task['inject_time'])
        print('\n' + '=' * 88)
        print(f"CASE {task['case_id']} | inject_time={inject} | services={len(task.get('candidate_services', []))}")
        files = task.get('files', {})
        for kind in ('logs', 'traces'):
            name = files.get(kind, f'{kind}.parquet')
            path = case_dir / name
            print(f'\n[{kind.upper()}] file={path} exists={path.exists()} size={path.stat().st_size if path.exists() else 0}')
            if not path.exists():
                continue
            df = pd.read_parquet(path)
            print('rows=', len(df))
            print('columns=', list(df.columns))
            print('dtypes=', {str(c): str(t) for c, t in df.dtypes.items()})
            lower = {str(c).strip().lower(): c for c in df.columns}
            time_candidates = [lower[k] for k in ('timestamp','time','starttime','start_time','starttimeunixnano','start_time_unix_nano') if k in lower]
            for col in time_candidates:
                s = pd.to_numeric(df[col], errors='coerce').dropna()
                if len(s):
                    print(f'time {col!r}: min={s.min()} max={s.max()} sample={s.head(5).tolist()}')
                    x = float(s.iloc[0])
                    if abs(x) >= 1e17: sec=x/1e9
                    elif abs(x) >= 1e14: sec=x/1e6
                    elif abs(x) >= 1e11: sec=x/1e3
                    else: sec=x
                    print(f'  first numeric interpreted as unix seconds={sec}; delta_to_inject={sec-inject:.3f}s')
                else:
                    print(f'time {col!r}: non-numeric samples={df[col].dropna().head(5).tolist()}')
            if kind == 'logs':
                msg_col = lower.get('message') or lower.get('log') or lower.get('line')
                svc_col = lower.get('container_name') or lower.get('container') or lower.get('service')
                if msg_col:
                    msgs = df[msg_col].fillna('').astype(str)
                    matched = msgs.map(lambda x: bool(ERROR_RE.search(x)))
                    print(f'ERROR_RE matches: {int(matched.sum())}/{len(df)}')
                    print('sample messages:')
                    for x in msgs.head(8):
                        print('  ', x[:260].replace('\n',' '))
                    print('matched message samples:')
                    for x in msgs[matched].head(8):
                        print('  ', x[:260].replace('\n',' '))
                if svc_col:
                    print('top container names:', df[svc_col].fillna('').astype(str).value_counts().head(12).to_dict())
            else:
                for key in ('traceid','spanid','parentspanid','servicename'):
                    c = lower.get(key)
                    if c:
                        print(f'{c}: non-empty={int(df[c].notna().sum())}, samples={df[c].dropna().astype(str).head(4).tolist()}')

if __name__ == '__main__':
    main()
