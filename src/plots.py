"""Standalone SVG charts. Each mark uses the values exported to the companion CSV."""
from html import escape
import math

from dataset import PROGRAMS
from experiment import METHODS

INK, MUTED, GRID = '#172c3e', '#465e70', '#d9e2e7'
COLORS = {'MemOven': '#00766b', 'FaaSCache': '#bd501c', 'RainbowCake': '#5947a0'}
TITLES = {7: 'End-to-end latency by program', 8: 'End-to-end latency CDF',
          9: 'Overall cold start ratio', 10: 'Highest smoothed cold rate by user',
          12: 'Cold starts at three memory budgets'}
SOURCES = {'azure': '(a) Azure', 'r1': '(b) Huawei R1'}
DASH = {'MemOven': '', 'FaaSCache': '11 5', 'RainbowCake': '3 4'}
WIDTH = 1320
HEIGHT = {7: 872, 8: 598, 9: 480, 10: 480, 12: 720}


def outer(values, minimum=1):
    """Four equal, readable y-axis intervals."""
    peak = max([minimum, *values])
    scale = 10 ** math.floor(math.log10(peak/4))
    return 4 * scale * next(x for x in (1, 1.25, 1.5, 2, 2.5, 3, 4, 5, 6, 7.5, 8, 10, 12.5)
                            if x*scale*4 >= peak)


class Canvas:
    def __init__(self, number, label, h, methods):
        self.body = [f'<svg xmlns="http://www.w3.org/2000/svg" width="{WIDTH}" height="{h}" '
                     f'viewBox="0 0 {WIDTH} {h}" role="img" aria-labelledby="title context">',
                     f'<title id="title">Figure {number}. {TITLES[number]}</title>',
                     f'<desc id="context">{escape(label)}</desc>',
                     '<style>text{font-family:Inter,Arial,"Noto Sans CJK SC",sans-serif;'
                     'font-variant-numeric:tabular-nums}</style>',
                     '<rect width="100%" height="100%" fill="#ffffff"/>']
        self.text(44, 48, f'Fig. {number}', 23, fill=COLORS['MemOven'], bold=True)
        self.line(139, 26, 139, 52, '#aebbc3', 1.5)
        self.text(161, 48, TITLES[number], 25, bold=True)
        demo = label.startswith('Example only')
        self.text(44, 80, label, 16, fill='#984013' if demo else MUTED, bold=demo)
        self.line(44, 100, 1276, 100)
        for j, name in enumerate(methods):
            x = 808+j*159
            if number == 12:
                self.point(x+7, 41, COLORS[name], name, 7 if not j else 4)
            elif number == 8:
                self.path(f'M{x-4} 41h22', COLORS[name], 3, DASH[name])
            else:
                self.rect(x, 34, 14, 14, COLORS[name])
            self.text(x+25, 46, name, 15, bold=True)

    def text(self, x, y, value, size=14, anchor='start', fill=INK, bold=False):
        self.body.append(f'<text x="{x:.2f}" y="{y:.2f}" fill="{fill}" font-size="{size}" '
                         f'font-weight="{700 if bold else 400}" text-anchor="{anchor}">'
                         f'{escape(str(value))}</text>')

    def rect(self, x, y, w, h, color, title=''):
        title_tag = f'<title>{escape(title)}</title>' if title else ''
        self.body.append(f'<rect x="{x:.2f}" y="{y:.2f}" width="{w:.2f}" height="{h:.2f}" '
                         f'fill="{color}">{title_tag}</rect>')

    def path(self, d, color, width=1, dash=''):
        extra = f' stroke-dasharray="{dash}"' if dash else ''
        self.body.append(f'<path d="{d}" fill="none" stroke="{color}" stroke-width="{width}"'
                         f' stroke-linejoin="round"{extra}/>')

    def line(self, x1, y1, x2, y2, color=GRID, width=1):
        self.path(f'M{x1:.2f} {y1:.2f}L{x2:.2f} {y2:.2f}', color, width)

    def point(self, x, y, color, title, radius=4.5):
        self.body.append(f'<circle cx="{x:.2f}" cy="{y:.2f}" r="{radius}" fill="white" '
                         f'stroke="{color}" stroke-width="2.6"><title>{escape(title)}</title></circle>')

    def axis(self, x, y, w, h, top, unit=''):
        for i in range(5):
            at = y-i*h/4
            self.line(x, at, x+w, at, GRID if i else '#8499a6')
            self.text(x-14, at+5, f'{i*top/4:g}'+unit, anchor='end', fill=MUTED)

    def save(self, path):
        path.write_text('\n'.join(self.body+['</svg>', '']), encoding='utf-8')


def programs(chart, rows):
    chart.rect(44, 119, 14, 15, MUTED)
    chart.text(67, 132, 'Mean', 15)
    chart.point(151, 126, MUTED, 'Nearest-rank 90th percentile')
    chart.text(164, 132, 'p90', 15)
    chart.text(244, 132, 'Scheduled arrival to response (ms)   ·   NA indicates no measured calls', 15, fill=MUTED)
    data = {(r['source'], r['program'], r['method']): r for r in rows}
    x0, w, h = 112, 1160, 225
    for j, (src, name) in enumerate(SOURCES.items()):
        y = 431+j*350
        top = outer([r[k] for r in rows if r['source'] == src for k in ('mean_ms', 'p90_ms')
                     if r[k] is not None])
        chart.text(44, y-h-25, name, 19, bold=True)
        n = data[src, 'Overall', 'MemOven']['requests']
        chart.text(1272, y-h-25, f'{n:,} measured calls per method', 15, 'end', MUTED)
        chart.rect(x0, y-h, w/10, h, '#edf6f5')
        chart.axis(x0, y, w, h, top)
        for k, prog in enumerate(('Overall', *PROGRAMS)):
            center = x0+(k+.5)*w/10
            chart.text(center, y+24, prog, 14, 'middle', bold=not k)
            count = data[src, prog, 'MemOven']['requests']
            chart.text(center, y+44, f'{count:,}', 13, 'middle', MUTED)
            for i, (method, color) in enumerate(COLORS.items()):
                p = data[src, prog, method]
                x = center+25*(i-1)
                if not p['requests']:
                    chart.text(x, y-7, 'NA', 11, 'middle', MUTED)
                    continue
                bar = p['mean_ms']*h/top
                high = p['p90_ms']*h/top
                chart.rect(x-9.5, y-bar, 19, bar, color, f'{method} mean {p["mean_ms"]:.3f} ms')
                chart.line(x, y-bar, x, y-high, color, 1.7)
                chart.point(x, y-high, color, f'{method} p90 {p["p90_ms"]:.3f} ms', 5)
    chart.text(44, 856, 'Counts below each label are requests per method. Each source uses its own latency scale.', 14, fill=MUTED)


def cdf(chart, rows):
    chart.text(44, 133, 'Share of calls completed within each latency threshold. The CSV retains the tail beyond 1,200 ms.', 15, fill=MUTED)
    for j, (src, label) in enumerate(SOURCES.items()):
        x, y, w, h = 100+j*636, 472, 533, 266
        chart.text(x-48, y-h-27, label, 19, bold=True)
        n = next(r['requests'] for r in rows if r['source'] == src)
        chart.text(x+w, y-h-27, f'{n:,} calls per method', 15, 'end', MUTED)
        chart.axis(x, y, w, h, 1)
        for t in range(0, 1201, 200):
            chart.text(x+w*t/1200, y+25, t, anchor='middle')
        chart.text(x+w/2, y+52, 'Latency (ms)', 15, 'middle', bold=True)
        for i, (m, color) in enumerate(COLORS.items()):
            points = [f'M{x} {y}']
            last = 0
            for row in rows:
                if row['source'] == src and row['method'] == m and row['threshold_ms'] <= 1200:
                    if row['cdf'] != last:
                        points.append(f'H{x+w*row["threshold_ms"]/1200:.2f} V{y-h*row["cdf"]:.2f}')
                    last = row['cdf']
            points.append(f'H{x+w}')
            chart.path(' '.join(points), color, 2.8, DASH[m])
            chart.text(x+w*(i+.5)/3, 567, f'{m}  {last:.1%}', 14, 'middle', color, True)
    chart.text(44, 547, 'At 1,200 ms', 13, fill=MUTED)
    chart.text(680, 547, 'At 1,200 ms', 13, fill=MUTED)


def rates(chart, rows, key):
    top = min(100, outer([r[key] for r in rows]))
    for j, (src, name) in enumerate(SOURCES.items()):
        x, y, w = 176+j*636, 365, 390
        chart.text(x-132, 146, name, 19, bold=True)
        r = next(r for r in rows if r['source'] == src)
        count = (f"{r['active_users']:,} active users per method" if key == 'smoothed_pct'
                 else f"{r['requests']:,} measured calls per method")
        chart.text(x+w+64, 146, count, 15, 'end', MUTED)
        for k in range(5):
            t = x+k*w/4
            chart.line(t, 171, t, y)
            chart.text(t, y+24, f'{k*top/4:g}%', 14, 'middle', MUTED)
        for i, (method, color) in enumerate(COLORS.items()):
            row = next(r for r in rows if r['source'] == src and r['method'] == method)
            width = w*row[key]/top
            at = 185+i*65
            chart.text(x-13, at+23, method, 15, 'end')
            chart.rect(x, at, width, 34, color, f'{row["cold"]} cold out of {row["requests"]}')
            chart.text(x+width+8, at+23, f'{row[key]:.2f}%', 15, bold=True)
    chart.line(44, 414, 1276, 414)
    note = ('The active user with the highest smoothed rate can vary by method. Rates are smoothed toward 5%. See fig10-users.csv for counts and raw rates.'
            if key == 'smoothed_pct' else
            'A cold start includes a new instance or partial reuse at layers 1 and 2. All measured requests enter the denominator.')
    chart.text(44, 449, note, 15, fill=MUTED)


def memory(chart, rows):
    x, y, w, h = 108, 444, 1120, 245
    vals = [r['avg_available_gb'] for r in rows]
    pad = max(1, (max(vals)-min(vals))*.07)
    left, right = max(0, min(vals)-pad), max(vals)+pad
    top = min(100, outer([r['cold_pct'] for r in rows]))
    chart.text(44, 134, 'Azure · Each point pairs the measured cold rate with average cluster memory available under the trace budget.', 15, fill=MUTED)
    chart.text(44, 171, 'Cold start ratio', 16, bold=True)
    chart.axis(x, y, w, h, top, '%')
    for j in range(6):
        chart.text(x+j*w/5, y+25, f'{left+(right-left)*j/5:.2f}', 14, 'middle', MUTED)
    points = {(r['method'], r['capacity_gb']):r for r in rows}
    for name in ('MemOven', 'FaaSCache'):
        last = None
        for gb in (28, 30, 32):
            row = points.get((name, gb))
            if not row:
                last = None
                continue
            pt = (x+(row['avg_available_gb']-left)*w/(right-left), y-row['cold_pct']*h/top)
            if last:
                chart.line(*last, *pt, COLORS[name], 3 if name == 'MemOven' else 2)
            last = pt
            chart.point(*pt, COLORS[name], f'{name} at {gb} GB per worker, '
                        f'{row["avg_available_gb"]:.6f} GB available, {row["cold_pct"]:.2f}% cold',
                        radius=8 if name == 'MemOven' else 4)
    chart.text(x+w/2, 500, 'Mean available memory from trace charges (GB across all workers)', 15, 'middle', bold=True)
    chart.rect(44, 523, 1232, 39, '#eef3f5')
    cols = (65, 475, 712, 965, 1245)
    for j, heading in enumerate(('Per worker', 'Mean available', 'MemOven cold', 'FaaSCache cold', 'Time at zero')):
        chart.text(cols[j], 548, heading, 15, 'end' if j else 'start', bold=True)
    for i, gb in enumerate((28, 30, 32)):
        pair = [points.get((name, gb)) for name in ('MemOven', 'FaaSCache')]
        info = pair[0] or pair[1]
        cells = [f'{gb} GB', f'{info["avg_available_gb"]:.3f} GB' if info else 'Missing',
                 *[f'{p["cold_pct"]:.3f}%' if p else 'Missing' for p in pair],
                 f'{info["zero_us"]/1e6:.6f} s' if info else 'Missing']
        for j, value in enumerate(cells):
            color = (INK, INK, COLORS['MemOven'], COLORS['FaaSCache'], INK)[j]
            chart.text(cols[j], 590+41*i, value, 15, 'end' if j else 'start', color, j in (2, 3))
        chart.line(44, 603+41*i, 1276, 603+41*i)


def draw(path, number, rows, label):
    names = list(METHODS.values())[:2 if number == 12 else 3]
    chart = Canvas(number, label, HEIGHT[number], names)
    if number == 7:
        programs(chart, rows)
    elif number == 8:
        cdf(chart, rows)
    elif number == 12:
        memory(chart, rows)
    else:
        rates(chart, rows, 'cold_pct' if number == 9 else 'smoothed_pct')
    chart.save(path)
