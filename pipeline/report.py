"""A one-page HTML report of the last run."""

from html import escape

STYLE = """
:root{color-scheme:light dark;--bg:light-dark(#fff,#0d1117);--card:light-dark(#fff,#151b23);--head:light-dark(#f6f8fa,#1c232c);
--ink:light-dark(#1f2328,#f0f6fc);--soft:light-dark(#59636e,#9198a1);--line:light-dark(#d1d9e0,#3d444d);
--good:light-dark(#1a7f37,#3fb950);--warn:light-dark(#8a5a00,#d29922);--bad:light-dark(#cf222e,#ff7b72)}
body{margin:0;background:var(--bg);color:var(--ink);font:16px/1.5 system-ui,"Segoe UI",sans-serif}
header,main{max-width:1100px;box-sizing:border-box;margin:auto;padding:28px max(3vw,20px)}
header{padding-bottom:0}main{display:grid;gap:28px}
h1{margin:0;font-size:32px;line-height:1.15;color:var(--good)}.bad h1{color:var(--bad)}
header p{margin:6px 0 0;color:var(--soft)}h2{margin:0 0 12px;font-size:19px}
.flow{display:flex;gap:4px;height:58px}.flow div{border-radius:6px;padding:6px 12px;min-width:max-content;line-height:1.25;font-size:14px}
.flow b{display:block;font-size:19px}.loaded{background:light-dark(#1a7f37,#238636);color:#fff}
.replaced{background:light-dark(#dfe4e9,#3d444d)}.rejected{background:light-dark(#ffcecb,#8e1519)}
.table{border:1px solid var(--line);border-radius:6px;overflow:hidden;background:var(--card)}
table{width:100%;border-collapse:collapse}th,td{text-align:left;padding:9px 16px;border-top:1px solid var(--line)}
thead th{border:0;font-size:14px;color:var(--soft);background:var(--head)}
.p{color:var(--good)}.w{color:var(--warn)}.f{color:var(--bad)}.p,.w,.f{font-weight:600}
.two{display:grid;grid-template-columns:repeat(auto-fit,minmax(300px,1fr));gap:28px}
"""


def _table(head, rows):
    cells = lambda tag, row: "".join(f"<{tag}>{c}</{tag}>" for c in row)
    return f"<div class='table'><table><thead><tr>{cells('th', head)}</tr></thead><tbody>" + "".join(
        f"<tr>{cells('td', r)}</tr>" for r in rows) + "</tbody></table></div>"


def write_report(con, result, path):
    def status(r):
        if r.passed:
            return '<span class="p">Passed</span>'
        return f'<span class="{"f" if r.blocks else "w"}">{"Failed" if r.blocks else "Warning"}</span>, {r.bad_rows} rows'

    c = result.counts
    newest = con.execute("SELECT max(load_date) FROM raw.orders").fetchone()[0]
    flow = "".join(f'<div class="{k}" style="flex:{c[k]}"><b>{c[k]}</b>{k}</div>'
                   for k in ("loaded", "replaced", "rejected") if c[k])
    reasons = con.execute("""SELECT reject_reason, count(*) FROM work.rejected_orders
                             GROUP BY 1 ORDER BY 2 DESC, 1""").fetchall()
    sales = con.execute("""SELECT country, sum(orders), sum(revenue) FROM work.daily_sales
                           GROUP BY 1 ORDER BY 3 DESC""").fetchall()
    passed = sum(r.passed for r in result.checks)
    title = "Published" if result.published else "Blocked: the old data is still in place"
    notes = "".join(f"<p>{escape(w)}</p>" for w in result.warnings)
    path.write_text(f"""<!DOCTYPE html><html lang="en"><meta charset="utf-8">
<meta name="viewport" content="width=device-width"><title>Pipeline report {result.day}</title><style>{STYLE}</style>
<header class="{'' if result.published else 'bad'}"><h1>{title}</h1>
<p>Data up to {newest}. {passed} of {len(result.checks)} checks passed.</p></header>
<main><section><h2>Where all {c['source']} source orders went</h2><div class="flow">{flow}</div>{notes}</section>
<section><h2>Checks</h2>{_table(['Check', 'Type', 'Result'],
        [(escape(r.check.name), r.check.group, status(r)) for r in result.checks])}</section>
<div class="two"><section><h2>Why orders were rejected</h2>{_table(['Reason', 'Orders'],
        [(escape(a), b) for a, b in reasons])}</section>
<section><h2>Sales by country</h2>{_table(['Country', 'Orders', 'Revenue'],
        [(escape(a or 'missing'), b, f'{d:,.2f}') for a, b, d in sales])}</section></div></main></html>""",
                    encoding="utf-8")
