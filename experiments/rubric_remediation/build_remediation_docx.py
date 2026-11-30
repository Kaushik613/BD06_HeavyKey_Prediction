"""Generate Heavy_Key_Prediction_Rubric_Remediation_Report.docx from Markdown."""
from __future__ import annotations

import re
from pathlib import Path

from docx import Document
from docx.enum.text import WD_ALIGN_PARAGRAPH
from docx.oxml import OxmlElement
from docx.oxml.ns import qn
from docx.shared import Inches, Pt, RGBColor

ROOT = Path(__file__).resolve().parents[2]
MD_PATH = ROOT / "Heavy_Key_Prediction_Rubric_Remediation_Report.md"
DOCX_PATH = ROOT / "Heavy_Key_Prediction_Rubric_Remediation_Report.docx"


def add_page_number(run) -> None:
    fldChar1 = OxmlElement("w:fldChar")
    fldChar1.set(qn("w:fldCharType"), "begin")
    instrText = OxmlElement("w:instrText")
    instrText.set(qn("xml:space"), "preserve")
    instrText.text = "PAGE"
    fldChar2 = OxmlElement("w:fldChar")
    fldChar2.set(qn("w:fldCharType"), "end")
    run._r.append(fldChar1)
    run._r.append(instrText)
    run._r.append(fldChar2)


def add_formatted_text(p, text: str) -> None:
    # Handle **bold** and `code` inline segments
    tokens = re.split(r"(\*\*[^*]+\*\*|`[^`]+`)", text)
    for tok in tokens:
        if not tok:
            continue
        if tok.startswith("**") and tok.endswith("**"):
            r = p.add_run(tok[2:-2])
            r.bold = True
        elif tok.startswith("`") and tok.endswith("`"):
            r = p.add_run(tok[1:-1])
            r.font.name = "Consolas"
            r.font.size = Pt(9.5)
        else:
            p.add_run(tok)


def build_docx() -> None:
    lines = MD_PATH.read_text(encoding="utf-8").splitlines()
    doc = Document()

    for section in doc.sections:
        section.top_margin = Inches(0.85)
        section.bottom_margin = Inches(0.85)
        section.left_margin = Inches(0.9)
        section.right_margin = Inches(0.9)
        footer_p = section.footer.paragraphs[0]
        footer_p.alignment = WD_ALIGN_PARAGRAPH.CENTER
        footer_p.add_run("BD-06 Rubric Gap Remediation Report  |  Page ")
        add_page_number(footer_p.add_run())

    normal = doc.styles["Normal"]
    normal.font.name = "Calibri"
    normal.font.size = Pt(10.5)

    # Title page
    tp = doc.add_paragraph()
    tp.alignment = WD_ALIGN_PARAGRAPH.CENTER
    tp.paragraph_format.space_before = Inches(1.8)
    r = tp.add_run("BD-06: Sketch-Based Heavy-Key Prediction Before the Shuffle\n")
    r.bold = True
    r.font.size = Pt(22)
    r.font.color.rgb = RGBColor(0x1F, 0x4E, 0x79)

    sub = doc.add_paragraph()
    sub.alignment = WD_ALIGN_PARAGRAPH.CENTER
    r2 = sub.add_run("Rubric Gap Remediation Report\n\n")
    r2.bold = True
    r2.font.size = Pt(15)
    r3 = sub.add_run(
        "BPAG Approximation, Scala Spark 3.5.4 SQL Extension,\n"
        "Sketch Tuning, TPC-DS Benchmarks, and Join Salting Verification\n\n"
        "Branch: rubric-gap-remediation  |  November 2026"
    )
    r3.font.size = Pt(11)
    doc.add_page_break()

    i = 0
    while i < len(lines):
        line = lines[i].rstrip()
        if not line or line == "---":
            i += 1
            continue

        # Image: ![alt](path)
        img_m = re.match(r"^!\[([^\]]*)\]\(([^)]+)\)$", line.strip())
        if img_m:
            alt, rel_path = img_m.groups()
            img_file = ROOT / rel_path
            if img_file.exists():
                p = doc.add_paragraph()
                p.alignment = WD_ALIGN_PARAGRAPH.CENTER
                p.add_run().add_picture(str(img_file), width=Inches(6.2))
                cap = doc.add_paragraph()
                cap.alignment = WD_ALIGN_PARAGRAPH.CENTER
                cr = cap.add_run(f"Figure: {alt}")
                cr.italic = True
                cr.font.size = Pt(9.5)
            i += 1
            continue

        # Table
        if line.startswith("|") and i + 1 < len(lines) and lines[i + 1].strip().startswith("|---"):
            headers = [c.strip() for c in line.strip("|").split("|")]
            i += 2
            rows_data = []
            while i < len(lines) and lines[i].startswith("|"):
                rows_data.append([c.strip() for c in lines[i].strip("|").split("|")])
                i += 1
            table = doc.add_table(rows=1 + len(rows_data), cols=len(headers))
            table.style = "Light Grid Accent 1"
            for ci, h in enumerate(headers):
                cell = table.rows[0].cells[ci]
                cell.text = ""
                run = cell.paragraphs[0].add_run(h)
                run.bold = True
                run.font.size = Pt(9)
            for ri, rdata in enumerate(rows_data, start=1):
                for ci in range(min(len(headers), len(rdata))):
                    cell = table.rows[ri].cells[ci]
                    cell.text = ""
                    p = cell.paragraphs[0]
                    add_formatted_text(p, rdata[ci])
                    for run in p.runs:
                        run.font.size = Pt(8.5)
            doc.add_paragraph()
            continue

        if line.startswith("# "):
            # Skip top-level title (already on title page)
            i += 1
            continue
        if line.startswith("## "):
            doc.add_heading(line[3:].strip(), level=1)
            i += 1
            continue
        if line.startswith("### "):
            doc.add_heading(line[4:].strip(), level=2)
            i += 1
            continue
        if line.startswith("- ") or re.match(r"^\d+\.\s", line):
            is_num = not line.startswith("- ")
            text = re.sub(r"^(-\s|\d+\.\s)", "", line)
            p = doc.add_paragraph(style="List Number" if is_num else "List Bullet")
            add_formatted_text(p, text)
            i += 1
            continue

        p = doc.add_paragraph()
        add_formatted_text(p, line)
        i += 1

    doc.save(DOCX_PATH)
    print(f"Saved {DOCX_PATH} ({DOCX_PATH.stat().st_size:,} bytes)")


if __name__ == "__main__":
    build_docx()

