#!/usr/bin/env python3
"""Generate the data lake architecture diagram from one spec.

Outputs (next to this script): architecture.drawio (editable in app.diagrams.net),
architecture.svg, architecture.png (needs `rsvg-convert`, optional).
"""
import html
import os
import shutil
import subprocess

OUT = os.path.dirname(os.path.abspath(__file__))
W, H = 1660, 985
CARD_H = 58
CW = 156

STORAGE, INTEGRATION, ANALYTICS, GENERIC = "#7AA116", "#E7157B", "#8C4FFF", "#232F3E"

# id: (cx, cy, name, subtitle, colour, glyph, draw.io icon, width)
NODES = {
    "sources":  (80, 230, "Retail apps", "POS, web, app", GENERIC, "App", "mxgraph.aws4.client", 130),
    "firehose": (300, 230, "Data Firehose", "buffer + gzip", ANALYTICS, "FH", "mxgraph.aws4.kinesis_data_firehose", CW),
    "s3raw":    (516, 230, "S3 raw zone", "JSON (gzip)", STORAGE, "S3", "mxgraph.aws4.s3", CW),
    "etl1":     (732, 230, "Glue ETL", "JSON to Parquet", ANALYTICS, "ETL", "mxgraph.aws4.glue", CW),
    "s3cur":    (948, 230, "S3 curated zone", "Parquet by date", STORAGE, "S3", "mxgraph.aws4.s3", CW),
    "etl2":     (1164, 230, "Glue ETL", "daily KPI rollups", ANALYTICS, "ETL", "mxgraph.aws4.glue", CW),
    "s3agg":    (1380, 230, "S3 aggregated", "KPI tables", STORAGE, "S3", "mxgraph.aws4.s3", CW),
    "crawler":  (516, 560, "Glue Crawlers", "schema discovery", ANALYTICS, "CR", "mxgraph.aws4.glue", CW),
    "catalog":  (732, 560, "Glue Catalog", "central metadata", ANALYTICS, "DC", "mxgraph.aws4.glue", CW),
    "athena":   (948, 560, "Athena", "serverless SQL", ANALYTICS, "ATH", "mxgraph.aws4.athena", CW),
    "spice":    (1164, 560, "SPICE", "in-memory cache", ANALYTICS, "SP", "mxgraph.aws4.quicksight", CW),
    "qs":       (1380, 560, "QuickSight", "exec dashboard", ANALYTICS, "QS", "mxgraph.aws4.quicksight", CW),
    "results":  (948, 760, "S3 results", "Athena output", STORAGE, "S3", "mxgraph.aws4.s3", CW),
    "users":    (1380, 935, "Executives", "KPI dashboard", GENERIC, "Web", "mxgraph.aws4.users", 140),
}

GROUPS = [  # id, label, x, y, w, h, kind
    ("cloud", "AWS Cloud", 175, 64, 1470, 816, "cloud"),
    ("g_ingest", "Ingestion", 195, 165, 205, 130, "zone"),
    ("g_lake", "S3 data lake", 425, 165, 1060, 130, "zone"),
    ("g_cat", "Catalog", 425, 490, 415, 140, "zone"),
    ("g_an", "Analytics", 855, 490, 630, 340, "zone"),
]

SIDE = {"l": (0, .5), "r": (1, .5), "t": (.5, 0), "b": (.5, 1)}

# src, side, dst, side, badge, style
EDGES = [
    ("sources", "r", "firehose", "l", 1, "main"),
    ("firehose", "r", "s3raw", "l", 2, "main"),
    ("s3raw", "r", "etl1", "l", 3, "main"),
    ("etl1", "r", "s3cur", "l", 4, "main"),
    ("s3cur", "r", "etl2", "l", 5, "main"),
    ("etl2", "r", "s3agg", "l", 6, "main"),
    ("athena", "r", "spice", "l", 7, "main"),
    ("spice", "r", "qs", "l", 8, "main"),
    ("qs", "b", "users", "t", 9, "main"),
    ("crawler", "t", "s3raw", "b", None, "side"),
    ("crawler", "r", "catalog", "l", None, "side"),
    ("catalog", "t", "etl1", "b", None, "side"),
    ("catalog", "r", "athena", "l", None, "side"),
    ("athena", "t", "s3cur", "b", None, "side"),
    ("athena", "b", "results", "t", None, "side"),
]

# text, x, y, anchor
EDGE_TEXTS = [
    ("infer schema", 526, 400, "start"),
    ("read schema", 742, 400, "start"),
    ("SQL on Parquet", 958, 400, "start"),
    ("results", 958, 665, "start"),
    ("tables", 624, 552, "middle"),
]

NOTES = [  # text, x, y, size
    ("Intelligent-Tiering and lifecycle policies on every zone", 1010, 285, 11),
    ("crawls raw, curated and aggregated zones", 437, 618, 11),
]

LEGEND = [
    "Transactions streamed to Firehose",
    "Firehose delivers gzip JSON to raw",
    "Glue job reads raw JSON",
    "Writes partitioned Parquet",
    "Aggregation job reads curated",
    "Writes KPI tables (aggregated)",
    "Athena results imported to SPICE",
    "SPICE serves QuickSight",
    "Executives view the dashboard",
]
LEGEND_BOX = (190, 645, 300, 225)


def esc(t):
    return html.escape(t, quote=True)


def box(nid):
    cx, cy, *_r, w = NODES[nid]
    return cx - w / 2, cy - CARD_H / 2, w, CARD_H


def anchor(nid, side):
    x, y, w, h = box(nid)
    return {"l": (x, y + h / 2), "r": (x + w, y + h / 2), "t": (x + w / 2, y), "b": (x + w / 2, y + h)}[side]


def mid(e):
    (x1, y1), (x2, y2) = anchor(e[0], e[1]), anchor(e[2], e[3])
    return (x1 + x2) / 2, (y1 + y2) / 2


def svg():
    o = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{W}" height="{H}" viewBox="0 0 {W} {H}" font-family="Liberation Sans, Arial, Helvetica, sans-serif">',
        '<defs><marker id="arrow" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="8" markerHeight="8" orient="auto-start-reverse"><path d="M0,0 L10,5 L0,10 z" fill="#232F3E"/></marker>'
        '<marker id="arrow-side" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse"><path d="M0,0 L10,5 L0,10 z" fill="#6B7785"/></marker></defs>',
        f'<rect width="{W}" height="{H}" fill="#ffffff"/>',
        '<text x="20" y="34" font-size="22" font-weight="bold" fill="#232F3E">Serverless Data Lake and Analytics Pipeline</text>',
        '<text x="20" y="56" font-size="13" fill="#687078">Kinesis Data Firehose + S3 + Glue + Athena + QuickSight</text>',
    ]
    for _g, label, x, y, w, h, kind in GROUPS:
        if kind == "cloud":
            o.append(f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="6" fill="none" stroke="#232F3E" stroke-width="2"/>')
            o.append(f'<text x="{x + 12}" y="{y + 22}" font-size="15" font-weight="bold" fill="#232F3E">{esc(label)}</text>')
        else:
            o.append(f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="8" fill="#F7F9FA" stroke="#8C98A4" stroke-width="1.3" stroke-dasharray="7 5"/>')
            o.append(f'<text x="{x + 12}" y="{y + 22}" font-size="13" font-weight="bold" fill="#545B64">{esc(label)}</text>')
    for s, sd, d, dd, _b, style in EDGES:
        (x1, y1), (x2, y2) = anchor(s, sd), anchor(d, dd)
        if style == "main":
            o.append(f'<path d="M{x1},{y1} L{x2},{y2}" fill="none" stroke="#232F3E" stroke-width="2.5" marker-end="url(#arrow)"/>')
        else:
            o.append(f'<path d="M{x1},{y1} L{x2},{y2}" fill="none" stroke="#6B7785" stroke-width="1.6" stroke-dasharray="6 4" marker-end="url(#arrow-side)"/>')
    for text, x, y, a in EDGE_TEXTS:
        w = len(text) * 5.6 + 8
        left = x - w / 2 if a == "middle" else x - 3
        o.append(f'<rect x="{left}" y="{y - 12}" width="{w}" height="16" fill="#ffffff" fill-opacity="0.9"/>')
        o.append(f'<text x="{x}" y="{y}" font-size="11" fill="#545B64" text-anchor="{a}">{esc(text)}</text>')
    for text, x, y, size in NOTES:
        o.append(f'<text x="{x}" y="{y}" font-size="{size}" font-style="italic" fill="#687078">{esc(text)}</text>')
    for nid, (cx, cy, name, sub, colour, glyph, _i, w) in NODES.items():
        x, y = cx - w / 2, cy - CARD_H / 2
        o.append(f'<rect x="{x}" y="{y}" width="{w}" height="{CARD_H}" rx="7" fill="#ffffff" stroke="#9AA5B1" stroke-width="1.5"/>')
        o.append(f'<rect x="{x + 8}" y="{cy - 17}" width="34" height="34" rx="5" fill="{colour}"/>')
        o.append(f'<text x="{x + 25}" y="{cy + 4}" font-size="11" font-weight="bold" fill="#ffffff" text-anchor="middle">{esc(glyph)}</text>')
        o.append(f'<text x="{x + 49}" y="{cy - 3}" font-size="12.5" font-weight="bold" fill="#232F3E">{esc(name)}</text>')
        o.append(f'<text x="{x + 49}" y="{cy + 13}" font-size="10.5" fill="#687078">{esc(sub)}</text>')
    for e in EDGES:
        if e[4]:
            bx, by = mid(e)
            o.append(f'<circle cx="{bx}" cy="{by}" r="11" fill="#232F3E" stroke="#ffffff" stroke-width="2"/>')
            o.append(f'<text x="{bx}" y="{by + 4}" font-size="11" font-weight="bold" fill="#ffffff" text-anchor="middle">{e[4]}</text>')
    lx, ly, lw, lh = LEGEND_BOX
    o.append(f'<rect x="{lx}" y="{ly}" width="{lw}" height="{lh}" rx="8" fill="#ffffff" stroke="#9AA5B1"/>')
    o.append(f'<text x="{lx + 12}" y="{ly + 22}" font-size="13" font-weight="bold" fill="#232F3E">Data flow</text>')
    for i, line in enumerate(LEGEND, 1):
        y = ly + 22 + i * 19
        o.append(f'<circle cx="{lx + 20}" cy="{y - 4}" r="8" fill="#232F3E"/>')
        o.append(f'<text x="{lx + 20}" y="{y}" font-size="9.5" font-weight="bold" fill="#ffffff" text-anchor="middle">{i}</text>')
        o.append(f'<text x="{lx + 36}" y="{y}" font-size="11" fill="#232F3E">{esc(line)}</text>')
    o.append(f'<line x1="{lx + 12}" y1="{ly + lh - 14}" x2="{lx + 44}" y2="{ly + lh - 14}" stroke="#6B7785" stroke-width="1.6" stroke-dasharray="6 4"/>')
    o.append(f'<text x="{lx + 52}" y="{ly + lh - 10}" font-size="11" fill="#545B64">metadata and query flows</text>')
    o.append("</svg>")
    return "\n".join(o)


def drawio():
    c = []
    geo = lambda x, y, w, h: f'<mxGeometry x="{x}" y="{y}" width="{w}" height="{h}" as="geometry"/>'
    for gid, label, x, y, w, h, kind in GROUPS:
        if kind == "cloud":
            st = "rounded=1;arcSize=1;whiteSpace=wrap;html=1;fillColor=none;strokeColor=#232F3E;strokeWidth=2;verticalAlign=top;align=left;spacingLeft=12;spacingTop=2;fontStyle=1;fontSize=15;fontColor=#232F3E;"
        else:
            st = "rounded=1;arcSize=2;whiteSpace=wrap;html=1;fillColor=#F7F9FA;strokeColor=#8C98A4;dashed=1;dashPattern=7 5;verticalAlign=top;align=left;spacingLeft=12;spacingTop=2;fontStyle=1;fontSize=13;fontColor=#545B64;"
        c.append(f'<mxCell id="{gid}" value="{esc(label)}" style="{st}" vertex="1" parent="1">{geo(x, y, w, h)}</mxCell>')
    for nid, (cx, cy, name, sub, colour, _g, icon, w) in NODES.items():
        v = f'&lt;b&gt;{esc(name)}&lt;/b&gt;&lt;br&gt;&lt;font style=&quot;font-size:10px&quot; color=&quot;#687078&quot;&gt;{esc(sub)}&lt;/font&gt;'
        c.append(f'<mxCell id="{nid}" value="{v}" style="rounded=1;arcSize=12;whiteSpace=wrap;html=1;align=left;verticalAlign=middle;spacingLeft=46;fillColor=#FFFFFF;strokeColor=#9AA5B1;strokeWidth=1.5;fontSize=12;fontColor=#232F3E;" vertex="1" parent="1">{geo(cx - w / 2, cy - CARD_H / 2, w, CARD_H)}</mxCell>')
        c.append(f'<mxCell id="{nid}_icon" value="" style="sketch=0;outlineConnect=0;fontColor=#232F3E;fillColor={colour};strokeColor=#ffffff;dashed=0;html=1;aspect=fixed;shape=mxgraph.aws4.resourceIcon;resIcon={icon};" vertex="1" parent="{nid}">{geo(8, 12, 34, 34)}</mxCell>')
    for i, (s, sd, d, dd, _b, style) in enumerate(EDGES, 1):
        ex, ey = SIDE[sd]
        nx, ny = SIDE[dd]
        look = "endArrow=block;endFill=1;strokeWidth=2.5;strokeColor=#232F3E;" if style == "main" else "endArrow=block;endFill=1;strokeWidth=1.6;strokeColor=#6B7785;dashed=1;dashPattern=6 4;"
        c.append(f'<mxCell id="edge{i}" value="" style="edgeStyle=orthogonalEdgeStyle;rounded=0;html=1;{look}exitX={ex};exitY={ey};exitDx=0;exitDy=0;entryX={nx};entryY={ny};entryDx=0;entryDy=0;" edge="1" parent="1" source="{s}" target="{d}"><mxGeometry relative="1" as="geometry"/></mxCell>')
    for i, (text, x, y, a) in enumerate(EDGE_TEXTS, 1):
        w = int(len(text) * 6 + 10)
        left = x - w / 2 if a == "middle" else x - 3
        c.append(f'<mxCell id="label{i}" value="{esc(text)}" style="text;html=1;align=center;verticalAlign=middle;fontSize=11;fontColor=#545B64;" vertex="1" parent="1">{geo(left, y - 14, w, 18)}</mxCell>')
    for i, (text, x, y, size) in enumerate(NOTES, 1):
        c.append(f'<mxCell id="note{i}" value="{esc(text)}" style="text;html=1;align=left;verticalAlign=middle;fontSize={size};fontStyle=2;fontColor=#687078;" vertex="1" parent="1">{geo(x - 3, y - 14, 420, 18)}</mxCell>')
    for e in EDGES:
        if e[4]:
            bx, by = mid(e)
            c.append(f'<mxCell id="badge{e[4]}" value="{e[4]}" style="ellipse;whiteSpace=wrap;html=1;aspect=fixed;fillColor=#232F3E;strokeColor=#ffffff;strokeWidth=2;fontColor=#ffffff;fontStyle=1;fontSize=11;" vertex="1" parent="1">{geo(bx - 11, by - 11, 22, 22)}</mxCell>')
    lx, ly, lw, lh = LEGEND_BOX
    lg = "&lt;b&gt;Data flow&lt;/b&gt;&lt;br&gt;" + "&lt;br&gt;".join(f"{i}. {esc(t)}" for i, t in enumerate(LEGEND, 1)) + "&lt;br&gt;&lt;br&gt;&lt;i&gt;Dashed lines: metadata and query flows&lt;/i&gt;"
    c.append(f'<mxCell id="legend" value="{lg}" style="rounded=1;arcSize=3;whiteSpace=wrap;html=1;align=left;verticalAlign=top;spacingLeft=10;spacingTop=6;fillColor=#FFFFFF;strokeColor=#9AA5B1;fontSize=11;fontColor=#232F3E;" vertex="1" parent="1">{geo(lx, ly, lw, lh)}</mxCell>')
    c.append('<mxCell id="title" value="&lt;b&gt;&lt;font style=&quot;font-size:22px&quot;&gt;Serverless Data Lake and Analytics Pipeline&lt;/font&gt;&lt;/b&gt;&lt;br&gt;&lt;font color=&quot;#687078&quot; style=&quot;font-size:13px&quot;&gt;Kinesis Data Firehose + S3 + Glue + Athena + QuickSight&lt;/font&gt;" style="text;html=1;align=left;verticalAlign=top;" vertex="1" parent="1">' + geo(20, 12, 700, 52) + '</mxCell>')
    body = "\n        ".join(c)
    return ('<mxfile host="app.diagrams.net" agent="generate_diagram.py" version="24.0.0">\n  <diagram id="architecture" name="Architecture">\n'
            f'    <mxGraphModel dx="{W}" dy="{H}" grid="1" gridSize="10" guides="1" tooltips="1" connect="1" arrows="1" fold="1" page="1" pageScale="1" pageWidth="{W}" pageHeight="{H}" math="0" shadow="0">\n'
            f'      <root>\n        <mxCell id="0"/>\n        <mxCell id="1" parent="0"/>\n        {body}\n      </root>\n    </mxGraphModel>\n  </diagram>\n</mxfile>\n')


def main():
    open(os.path.join(OUT, "architecture.svg"), "w", encoding="utf-8").write(svg())
    open(os.path.join(OUT, "architecture.drawio"), "w", encoding="utf-8").write(drawio())
    conv = shutil.which("rsvg-convert")
    if conv:
        subprocess.run([conv, "-z", "2", "-o", os.path.join(OUT, "architecture.png"), os.path.join(OUT, "architecture.svg")], check=True)
    print("done")


if __name__ == "__main__":
    main()
