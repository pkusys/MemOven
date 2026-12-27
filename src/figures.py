"""Render the requested series from either audited measurements or isolated example tables."""
import csv
import gzip
import json
from pathlib import Path
import tempfile

from dataset import PROGRAMS, ROOT, read, require, save
from evidence import collect_cases, required
from experiment import METHODS
import plots

DEMO = 'Example only · 30 min from a different input · Plotting demonstration'
EXAMPLE_DIR = ROOT/'examples/plotting-30min'


def collect(args):
    need = required(args.figure)
    found, provenance, _ = collect_cases(args.config, need, results=args.results,
                                        seconds=args.seconds, attempts=args.attempts,
                                        merge_groups=getattr(args, 'merge_groups', False))
    return found, provenance


def compare_programs(rows):
    by_key = {(r['source'], r['program'], r['method']): r for r in rows}
    comparisons = []
    for r in rows:
        if r['method'] != METHODS['oven']:
            continue
        for code in ('fc', 'rc'):
            base = by_key[r['source'], r['program'], METHODS[code]]
            require(base['requests'] == r['requests'], 'program counts differ across methods')
            for metric in ('mean_ms', 'p90_ms'):
                a, b = r[metric], base[metric]
                direction, diff, gain = 'NA', None, None
                if a is not None and b is not None:
                    direction = 'lower' if a < b else 'higher' if a > b else 'tie'
                    diff = a-b
                    gain = 100*(b-a)/b if b else None
                comparisons.append(dict(config=r['config'], source=r['source'], program=r['program'],
                                        requests=r['requests'], metric=metric, baseline=base['method'],
                                        memoven_ms=a, baseline_ms=b, delta_ms=diff, reduction_pct=gain,
                                        memoven_vs_baseline=direction))
    return comparisons


def write_table(path, rows):
    with path.open('w', newline='') as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]), lineterminator='\n')
        writer.writeheader()
        writer.writerows(rows)


def tables(found, figures):
    rows = {f:[] for f in figures}
    if 10 in figures:
        rows['10-users'] = []
    x = {}
    for name, (p, m, run) in found.items():
        src, method, gb = p['source'], p['method'], p['gb']
        base = dict(config=p['config'], case=name, run=run, source=src, method=METHODS[method],
                    workers=p['workers'], measured_s=p['measured_s'], capacity_gb=gb)
        require(m['measured'] == p['measured'] > 0, f'no valid denominator for {name}')
        if gb == 32:
            if 7 in rows:
                for kind in ('Overall', *PROGRAMS):
                    data = m['overall'] if kind == 'Overall' else m['programs'][kind]
                    rows[7].append(dict(**base, program=kind, **data))
            if 8 in rows:
                for t, count in m['cdf']:
                    rows[8].append(dict(**base, threshold_ms=t, at_or_below=count, requests=m['measured'],
                                        cdf=count/m['measured']))
            if 9 in rows:
                rows[9].append(dict(**base, requests=m['measured'], cold=m['cold'], cold_pct=m['cold_pct'],
                                    **{f'layer{i}':n for i,n in enumerate(m['layers'])}))
            if 10 in rows:
                rows['10-users'].extend(dict(**base, **r) for r in m['users'])
                worst = next(r for r in m['users'] if r['worst_smoothed'])
                raw = next(r for r in m['users'] if r['worst_raw'])
                rows[10].append(dict(**base, active_users=len(m['users']), owner=worst['owner'],
                                     cold=worst['cold'], requests=worst['requests'], w=worst['w'],
                                     raw_pct=worst['raw_pct'], smoothed_pct=worst['smoothed_pct'],
                                     raw_max_owner=raw['owner'], raw_max_cold=raw['cold'],
                                     raw_max_requests=raw['requests'], raw_max_pct=raw['raw_pct']))
        if 12 in rows and src == 'azure' and method in ('oven','fc'):
            b = m['budget']
            point = (b['area_kb_us'], b['duration_us'], b['capacity_kb'], b['zero_us'], b['peak_kb'])
            require(x.setdefault(gb, point) == point, f'Fig. 12 x values differ at {gb} GB')
            rows[12].append(dict(**base, **b, cold=m['cold'], requests=m['measured'], cold_pct=m['cold_pct']))
    if 7 in rows:
        rows['7-comparisons'] = compare_programs(rows[7])
    return rows


def render(dest, found, figures, label, *, provenance=None, demo=False):
    rows = tables(found, figures)
    notes = [label, '']
    if demo:
        notes.append('These measured slices use a different input from the included presets. They illustrate plotting only.')
    if 7 in rows:
        omitted = [r['source']+'/'+r['program'] for r in rows[7]
                   if r['method'] == METHODS['oven'] and r['requests'] == 0]
        if omitted:
            notes.append('No measured calls (NA) — '+', '.join(omitted))
        flags = [r for r in rows['7-comparisons'] if r['memoven_vs_baseline'] in ('higher', 'tie')]
        notes.append(f'{len(flags)} equal or higher MemOven latency cells. See fig7-comparisons.csv.')
        for r in flags:
            notes.append(f"{r['source']} · {r['program']} · {r['metric']} · {r['baseline']} · "
                         f"{r['memoven_vs_baseline']} ({r['delta_ms']:+.3f} ms)")
    if 12 in rows:
        zeros = [r for r in rows[12] if r['zero_us']]
        notes.append('Equal headroom verified for every available pair at the same capacity.')
        for r in zeros:
            notes.append(f"{r['case']} · zero headroom for {r['zero_us']/1e6:.6f} s · "
                         f"longest interval {r['longest_zero_us']/1e6:.6f} s")
        if not zeros:
            notes.append('No measured interval at zero headroom.')
    for key, table in rows.items():
        require(table, f'no usable rows for Figure {key}')
        if demo:
            table = [dict(purpose=DEMO, **item) for item in table]
        write_table(dest/f'fig{key}.csv', table)
    for n in figures:
        plots.draw(dest/f'fig{n}.svg', n, rows[n], label)
    (dest/'notes.txt').write_text('\n'.join(notes)+'\n', encoding='utf-8')
    if demo:
        sources = dict(purpose=DEMO, cases=list(found), missing=[], measured_minutes=30)
    elif provenance is not None:
        sources = provenance
    else:
        sources = {k:dict(run=v[2], input_sha256=v[0]['input_sha256'],
                          response_sha256=v[1]['response_sha256']) for k,v in found.items()}
    save(dest/'sources.json', sources)


def write(dest, found, figs, label, **options):
    dest.parent.mkdir(parents=True, exist_ok=True)
    require(not dest.exists(), f'{dest} already exists. Supply --out with a new directory.')
    with tempfile.TemporaryDirectory(dir=dest.parent) as work:
        stage = Path(work)/'figures'
        stage.mkdir()
        render(stage, found, figs, label, **options)
        stage.rename(dest)
    return dest


def generate(args):
    figures = sorted(set(args.figure))
    found, provenance = collect(args)
    p = next(iter(found.values()))[0]
    label = (f"{args.config} · {p['workers']} workers · {p['warmup_s']} s warm-up · "
             f"{p['measured_s']:,} s measured")
    ngroups = len({r['deployment'] for r in provenance.values()})
    if ngroups > 1:
        label += f' · {ngroups} deployments'
    suffix = 'full' if p['full'] else str(p['measured_s'])+'s'
    if not p['full']:
        label += ' · prefix only'
    dest = args.out or args.results/'figures'/(args.config+'-'+suffix)/('-'.join(map(str, figures)))
    return write(dest, found, figures, label, provenance=provenance)


def example(args):
    """Read only the compact plotting inputs. Never scan or open a result directory."""
    figures = sorted(set(args.figure))
    path = EXAMPLE_DIR/'summary.json.gz'
    require(path.is_file(), 'the 30-minute example file is missing. Check the archive.')
    with gzip.open(path, 'rt', encoding='utf-8') as src:
        data = json.load(src)
    require(data['purpose'] == DEMO and data['duration_s'] == 1800,
            'wrong plotting example or duration')
    found = {}
    for name in required(figures):
        require(name in data['cases'], 'missing example case '+name)
        p, m = data['cases'][name]
        require(p['case'] == name and p['config'] == '3h4' and not p['full'] and
                p['measured_s'] == 1800 and p['measured'] == m['measured'] and
                m['budget']['duration_us'] == 1_800_000_000, 'invalid example window')
        found[name] = (p, m, 'example-only')
    dest = args.out or ROOT/'example-figures'/'plotting-30min'/('-'.join(map(str, figures)))
    return write(dest, found, figures, DEMO, demo=True)
