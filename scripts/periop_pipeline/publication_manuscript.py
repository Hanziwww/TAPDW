from __future__ import annotations

import re
import shutil
import subprocess
from datetime import datetime
from pathlib import Path
from typing import Any

from PIL import Image, ImageDraw

from .common import atomic_write_json
from .publication import MANUSCRIPT_ROOT, export_publication_source_data


def _run(command: list[str], *, cwd: Path) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        command, cwd=cwd, text=True, encoding="utf-8", errors="replace",
        capture_output=True, check=False,
    )


def _locate(executable: str) -> str:
    path = shutil.which(executable)
    if not path:
        raise RuntimeError(f"Required manuscript tool not found: {executable}")
    return path


def _approximate_word_count() -> int:
    texts = []
    for path in [MANUSCRIPT_ROOT / "main.tex", *sorted((MANUSCRIPT_ROOT / "sections").glob("*.tex"))]:
        content = path.read_text(encoding="utf-8")
        content = re.sub(r"%.*", " ", content)
        content = re.sub(r"\\(?:cite|ref|cref|label|input|includegraphics)(?:\[[^]]*\])?\{[^}]*\}", " ", content)
        content = re.sub(r"\\[A-Za-z@]+\*?(?:\[[^]]*\])?", " ", content)
        content = re.sub(r"[{}$&_~^\\]", " ", content)
        texts.append(content)
    return len(re.findall(r"\b[A-Za-z][A-Za-z'-]*\b", "\n".join(texts)))


def _render_pdf(pdf: Path, render_root: Path) -> dict[str, Any]:
    pdftoppm = _locate("pdftoppm.exe")
    render_root.mkdir(parents=True, exist_ok=True)
    for old in render_root.glob("page-*.png"):
        old.unlink()
    command = [pdftoppm, "-png", "-r", "120", str(pdf), str(render_root / "page")]
    if Path(pdftoppm).suffix.lower() in {".cmd", ".bat"}:
        command = ["cmd", "/c", *command]
    result = _run(command, cwd=MANUSCRIPT_ROOT)
    if result.returncode != 0:
        raise RuntimeError("PDF rendering failed: " + result.stderr[-2000:])
    pages = sorted(render_root.glob("page-*.png"))
    if not pages:
        raise RuntimeError("PDF renderer produced no pages")

    thumbs = []
    for path in pages:
        with Image.open(path) as image:
            copy = image.convert("RGB")
            copy.thumbnail((340, 440))
            thumbs.append(copy)
    columns = 4
    rows = (len(thumbs) + columns - 1) // columns
    sheet = Image.new("RGB", (columns * 360, rows * 470), "white")
    draw = ImageDraw.Draw(sheet)
    for index, thumb in enumerate(thumbs):
        x = (index % columns) * 360 + 10
        y = (index // columns) * 470 + 25
        sheet.paste(thumb, (x, y))
        draw.text((x, 5 + (index // columns) * 470), f"Page {index + 1}", fill="#172B3A")
    contact_sheet = render_root / "contact_sheet.png"
    sheet.save(contact_sheet, dpi=(150, 150))
    return {"page_count": len(pages), "contact_sheet": str(contact_sheet), "page_images": [str(path) for path in pages]}


def build_data_descriptor() -> dict[str, Any]:
    export_publication_source_data("TAPDW-1.0")
    main = MANUSCRIPT_ROOT / "main.tex"
    if not main.exists():
        raise FileNotFoundError(f"LaTeX source not found: {main}")
    build_root = MANUSCRIPT_ROOT / "build"
    build_root.mkdir(parents=True, exist_ok=True)
    latexmk = _locate("latexmk")
    result = _run([
        latexmk,
        "-g",
        "-pdf",
        "-interaction=nonstopmode",
        "-halt-on-error",
        "-file-line-error",
        f"-outdir={build_root}",
        str(main.name),
    ], cwd=MANUSCRIPT_ROOT)
    log_path = build_root / "latexmk_output.txt"
    log_path.write_text(result.stdout + "\n" + result.stderr, encoding="utf-8")
    pdf = build_root / "main.pdf"
    if result.returncode != 0 or not pdf.exists():
        tail = (result.stdout + "\n" + result.stderr)[-4000:]
        raise RuntimeError("LaTeX compilation failed; see latexmk_output.txt\n" + tail)

    log_text = (build_root / "main.log").read_text(encoding="utf-8", errors="ignore") if (build_root / "main.log").exists() else ""
    warnings = []
    for pattern, label in (
        (r"Overfull \\hbox", "overfull_hbox"),
        (r"Overfull \\vbox", "overfull_vbox"),
        (r"LaTeX Warning: Reference .* undefined", "undefined_reference"),
        (r"Citation .* undefined", "undefined_citation"),
    ):
        count = len(re.findall(pattern, log_text))
        if count:
            warnings.append({"type": label, "count": count})
    render = _render_pdf(pdf, build_root / "rendered_pages")
    report = {
        "status": "compiled",
        "authoritative_source": str(main),
        "review_pdf": str(pdf),
        "approximate_body_word_count": _approximate_word_count(),
        "latex_warnings": warnings,
        "render": render,
        "draft_blockers": [
            "GitHub repository URL placeholder remains",
            "controlled human-data sharing authorization remains to be confirmed",
        ],
        "generated_at": datetime.now().astimezone().isoformat(),
    }
    atomic_write_json(build_root / "manuscript_build_report.json", report)
    return report
