#!/usr/bin/env python3
"""Build Heavy_Key_Prediction_Final_Optimization_Report.docx from Markdown."""
from __future__ import annotations

import re
from pathlib import Path
from docx import Document
from docx.shared import Inches, Pt, RGBColor
from docx.enum.text import WD_ALIGN_PARAGRAPH
from docx.oxml import parse_xml
from docx.oxml.ns import nsdecls

ROOT = Path(__file__).resolve().parents[2]
MD_PATH = ROOT / "Heavy_Key_Prediction_Final_Optimization_Report.md"
DOCX_PATH = ROOT / "Heavy_Key_Prediction_Final_Optimization_Report.docx"


def add_page_number(run) -> None:
    fldChar1 = parse_xml(r'<w:fldChar %s w:fldCharType="begin"/>' % nsdecls('w'))
    instrText = parse_xml(r'<w:instrText %s xml:space="preserve"> PAGE </w:instrText>' % nsdecls('w'))
    fldChar2 = parse_xml(r'<w:fldChar %s w:fldCharType="separate"/>' % nsdecls('w'))
    fldChar3 = parse_xml(r'<w:fldChar %s w:fldCharType="end"/>' % nsdecls('w'))
    run._r.append(fldChar1)
    run._r.append(instrText)
    run._r.append(fldChar2)
    run._r.append(fldChar3)


def set_cell_shading(cell, fill_hex: str) -> None:
    shading = parse_xml(f'<w:shd {nsdecls("w")} w:fill="{fill_hex}"/>')
    cell._tc.get_or_add_tcPr().append(shading)


def prevent_row_split(row) -> None:
    trPr = row._tr.get_or_add_trPr()
    trPr.append(parse_xml(f'<w:cantSplit {nsdecls("w")}/>'))


def repeat_header_row(row) -> None:
    trPr = row._tr.get_or_add_trPr()
    trPr.append(parse_xml(f'<w:tblHeader {nsdecls("w")}/>'))


def add_formatted_runs(p, text: str) -> None:
    parts = re.split(r'(\*\*.*?\*\*|`.*?`)', text)
    for part in parts:
        if not part:
            continue
        if part.startswith("**") and part.endswith("**"):
            r = p.add_run(part[2:-2])
            r.bold = True
        elif part.startswith("`") and part.endswith("`"):
            r = p.add_run(part[1:-1])
            r.font.name = "Consolas"
            r.font.size = Pt(9.5)
        else:
            p.add_run(part)


def main() -> None:
    doc = Document()
    for section in doc.sections:
        section.top_margin = Inches(0.85)
        section.bottom_margin = Inches(0.85)
        section.left_margin = Inches(0.85)
        section.right_margin = Inches(0.85)
        section.different_first_page_header_footer = True
        footer = section.footer
        fp = footer.paragraphs[0]
        fp.alignment = WD_ALIGN_PARAGRAPH.RIGHT
        fp.add_run("BD-06 Final Optimization Report  |  Page ")
        add_page_number(fp.add_run())

    normal = doc.styles["Normal"]
    normal.font.name = "Calibri"
    normal.font.size = Pt(10.5)
    normal.paragraph_format.space_after = Pt(4)

    # Title page
    tp = doc.add_paragraph()
    tp.alignment = WD_ALIGN_PARAGRAPH.CENTER
    tp.paragraph_format.space_before = Inches(1.8)
    r = tp.add_run("BD-06: Sketch-Based Heavy-Key Prediction Before the Shuffle\n")
    r.bold = True
    r.font.size = Pt(20)
    r.font.color.rgb = RGBColor(0x1B, 0x36, 0x5D)

    sp = doc.add_paragraph()
    sp.alignment = WD_ALIGN_PARAGRAPH.CENTER
    r2 = sp.add_run("Final Performance Optimization & <5% Scan-Overhead Report")
    r2.font.size = Pt(14)
    r2.font.color.rgb = RGBColor(0x3B, 0x69, 0x98)

    mp = doc.add_paragraph()
    mp.alignment = WD_ALIGN_PARAGRAPH.CENTER
    mp.paragraph_format.space_before = Inches(0.5)
    mp.add_run(
        "Branch: final-performance-optimization\n"
        "Apache Spark 3.5.4 (local[*]) | Scala 2.12.18 | Java 17 | Python 3.13.5\n"
        "Base Reference: Yang et al., Journal of Grid Computing (2023)"
    )

    doc.add_page_break()

    lines = MD_PATH.read_text(encoding="utf-8").splitlines()
    i = 0
    while i < len(lines):
        line = lines[i].rstrip()
        if not line or line == "---":
            i += 1
            continue
        if line.startswith("# "):
            i += 1
            continue
        if line.startswith("## "):
            h = doc.add_heading(line[3:].strip(), level=1)
            h.paragraph_format.keep_with_next = True
            i += 1
            continue
        if line.startswith("### "):
            h = doc.add_heading(line[4:].strip(), level=2)
            h.paragraph_format.keep_with_next = True
            i += 1
            continue
        m_img = re.match(r'^!\[(.*?)\]\((.*?)\)$', line)
        if m_img:
            caption, rel_path = m_img.group(1), m_img.group(2)
            img_path = ROOT / rel_path
            if img_path.exists():
                p = doc.add_paragraph()
                p.alignment = WD_ALIGN_PARAGRAPH.CENTER
                p.paragraph_format.keep_with_next = True
                p.add_run().add_picture(str(img_path), width=Inches(6.0))
                cp = doc.add_paragraph(f"Figure: {caption}")
                cp.alignment = WD_ALIGN_PARAGRAPH.CENTER
                cp.runs[0].italic = True
                cp.runs[0].font.size = Pt(9.5)
            i += 1
            continue
        if line.startswith("|"):
            tbl_lines = []
            while i < len(lines) and lines[i].strip().startswith("|"):
                tbl_lines.append(lines[i].strip())
                i += 1
            rows_data = []
            for tl in tbl_lines:
                cells = [c.strip() for c in tl.strip("|").split("|")]
                if all(re.match(r'^:?-+:?$', c) for c in cells):
                    continue
                rows_data.append(cells)
            if rows_data:
                table = doc.add_table(rows=len(rows_data), cols=len(rows_data[0]))
                table.style = "Table Grid"
                for r_idx, r_vals in enumerate(rows_data):
                    row_obj = table.rows[r_idx]
                    prevent_row_split(row_obj)
                    if r_idx == 0:
                        repeat_header_row(row_obj)
                    for c_idx, val in enumerate(r_vals):
                        cell = table.cell(r_idx, c_idx)
                        p = cell.paragraphs[0]
                        p.paragraph_format.space_before = Pt(2)
                        p.paragraph_format.space_after = Pt(2)
                        add_formatted_runs(p, val)
                        for run in p.runs:
                            run.font.size = Pt(9.0)
                            if r_idx == 0:
                                run.bold = True
                                run.font.color.rgb = RGBColor(0xFF, 0xFF, 0xFF)
                        if r_idx == 0:
                            set_cell_shading(cell, "1B365D")
                        elif r_idx % 2 == 1:
                            set_cell_shading(cell, "F4F6F9")
            continue
        if line.startswith("- "):
            p = doc.add_paragraph(style="List Bullet")
            add_formatted_runs(p, line[2:])
            i += 1
            continue
        m_num = re.match(r'^(\d+)\.\s+(.*)$', line)
        if m_num:
            p = doc.add_paragraph(style="List Number")
            add_formatted_runs(p, m_num.group(2))
            i += 1
            continue
        p = doc.add_paragraph()
        add_formatted_runs(p, line)
        i += 1

    doc.save(str(DOCX_PATH))
    print(f"✓ Saved: {DOCX_PATH} ({DOCX_PATH.stat().st_size:,} bytes)")


if __name__ == "__main__":
    main()
