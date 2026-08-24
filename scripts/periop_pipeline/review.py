from __future__ import annotations

import html
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import duckdb

from .common import RELEASE_ROOT, SILVER_ROOT, read_csv


def _latest_release() -> Path | None:
    candidates = [path for path in RELEASE_ROOT.iterdir()] if RELEASE_ROOT.exists() else []
    candidates = [path for path in candidates if (path / "warehouse.duckdb").exists()]
    return max(candidates, key=lambda path: path.stat().st_mtime) if candidates else None


def _summary(release_dir: Path | None) -> dict[str, Any]:
    assignments = read_csv(SILVER_ROOT / "source_encounter_assignments.csv")
    result: dict[str, Any] = {
        "release_id": release_dir.name if release_dir else None,
        "unresolved_source_assignments": sum(not row.get("encounter_id") for row in assignments),
        "assignment_count": len(assignments),
    }
    if release_dir:
        connection = duckdb.connect(str(release_dir / "warehouse.duckdb"), read_only=True)
        try:
            for table in ("patients", "encounters", "quality_issues", "llm_runs", "review_decisions"):
                result[f"{table}_rows"] = connection.execute(f'SELECT COUNT(*) FROM "{table}"').fetchone()[0]
        finally:
            connection.close()
    return result


def serve_review(*, host: str = "127.0.0.1", port: int = 8765, release_id: str | None = None) -> None:
    release_dir = RELEASE_ROOT / release_id if release_id else _latest_release()
    if release_dir and not (release_dir / "warehouse.duckdb").exists():
        raise RuntimeError(f"Release not found: {release_dir}")

    class Handler(BaseHTTPRequestHandler):
        def _send(self, status: int, content_type: str, body: bytes) -> None:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self) -> None:  # noqa: N802
            route = urlparse(self.path).path
            summary = _summary(release_dir)
            if route == "/api/summary":
                body = json.dumps(summary, ensure_ascii=False, indent=2).encode("utf-8")
                self._send(200, "application/json; charset=utf-8", body)
                return
            if route == "/":
                cards = "".join(
                    f"<div><strong>{html.escape(str(key))}</strong><br>{html.escape(str(value))}</div>"
                    for key, value in summary.items()
                )
                body = f"""<!doctype html><html lang='zh-CN'><meta charset='utf-8'>
                <meta name='viewport' content='width=device-width,initial-scale=1'>
                <title>Perioperative Data Review</title>
                <style>body{{font:15px system-ui;margin:2rem;max-width:1100px}}h1{{font-size:1.5rem}}
                main{{display:grid;grid-template-columns:repeat(auto-fit,minmax(210px,1fr));gap:1rem}}
                main div{{border:1px solid #d0d7de;border-radius:8px;padding:1rem;background:#f6f8fa}}
                footer{{margin-top:2rem;color:#57606a}}</style><h1>胸外科麻醉数据审核概览</h1>
                <main>{cards}</main><footer>仅绑定本机；页面不显示原始姓名、病例号、路径或 OCR 原文。</footer></html>"""
                self._send(200, "text/html; charset=utf-8", body.encode("utf-8"))
                return
            self._send(404, "text/plain; charset=utf-8", b"Not found")

        def log_message(self, format: str, *args: Any) -> None:
            return

    server = ThreadingHTTPServer((host, port), Handler)
    print(f"Review server: http://{host}:{port}/")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
