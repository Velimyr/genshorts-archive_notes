"""Пошук фото-кандидатів на Wikimedia Commons і Openverse для задачі «Тексти».

Запускається в GitHub Actions (.github/workflows/photo-search.yml), бо хмарні сесії Claude
виходять в інтернет зі спільної IP-адреси, яку обидва API обмежують (429).
Читає data/texts/_photo/queries.json, пише results.json поруч (data/texts/ — єдина тека,
де задачі «Тексти» дозволено створювати файли):
  queries: {"request": "<унікальний рядок>", "queries": ["Lviv market", {"q": "ЦДІАК 127", "type": "office"}]}
  type: bitmap (типово) — фото й картини, office — скани справ (PDF/DjVu), any — без фільтра;
  у q можна писати incategory:"…".
"""

import html
import json
import re
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

HERE = Path(__file__).resolve().parents[2] / "data" / "texts" / "_photo"
USER_AGENT = "genshorts-archive-notes/1.0 (https://github.com/Velimyr/genshorts-archive_notes)"
MAX_QUERIES = 12
PER_QUERY = 15
OPENVERSE_QUERIES = 5  # без ключа — 10 пошуків на добу з однієї адреси
BUDGET = 210  # секунд на всі повтори Commons: пошук часто відповідає «too busy»


class Retry(Exception):
    """Тимчасова відмова: after — скільки секунд просить зачекати сервер."""

    def __init__(self, reason: str, after: float = 0):
        super().__init__(reason)
        self.after = after


def get_json(base: str, params: dict) -> dict:
    request = urllib.request.Request(f"{base}?{urllib.parse.urlencode(params)}", headers={"User-Agent": USER_AGENT})
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            return json.load(response)
    except urllib.error.HTTPError as exc:
        after = exc.headers.get("Retry-After") or ""
        raise Retry(f"HTTP {exc.code}", float(after) if after.isdigit() else 0) from None
    except (urllib.error.URLError, OSError, ValueError) as exc:
        raise Retry(str(exc)) from None


def clean(value, limit: int = 300) -> str:
    text = " ".join(html.unescape(re.sub(r"<[^>]+>", " ", str(value or ""))).split())
    return text if len(text) <= limit else text[:limit - 1] + "…"


def commons(query: str, kind: str) -> list[dict]:
    search = query if kind == "any" else f"{query} filetype:{kind}"
    data = get_json("https://commons.wikimedia.org/w/api.php", {
        "action": "query", "format": "json", "generator": "search", "gsrnamespace": 6,
        "gsrlimit": PER_QUERY, "gsrsearch": search, "prop": "imageinfo|categories",
        "iiprop": "url|size|mime|extmetadata", "iiurlwidth": 1280, "clshow": "!hidden", "cllimit": "max"})
    if "error" in data:
        raise Retry(data["error"].get("code", "error"))
    found = []
    for page in sorted((data.get("query") or {}).get("pages", {}).values(), key=lambda p: p.get("index", 0)):
        info = (page.get("imageinfo") or [{}])[0]
        meta = {k: v.get("value") for k, v in (info.get("extmetadata") or {}).items()}
        found.append({
            "source": "Wikimedia Commons", "title": page["title"].removeprefix("File:"),
            "url": (info.get("thumburl") or info.get("url") or "").split("?")[0],
            "page": info.get("descriptionurl"), "width": info.get("width"), "height": info.get("height"),
            "mime": info.get("mime"), "license": clean(meta.get("LicenseShortName"), 60),
            "author": clean(meta.get("Artist"), 120), "date": clean(meta.get("DateTimeOriginal"), 60),
            "description": clean(meta.get("ImageDescription")),
            "categories": [c["title"].removeprefix("Category:") for c in page.get("categories", [])][:10],
            **({"pages": info["pagecount"]} if info.get("pagecount") else {})})
    return found


def openverse(query: str) -> list[dict]:
    data = get_json("https://api.openverse.org/v1/images/", {
        "q": query, "license": "by,by-sa,cc0,pdm", "page_size": PER_QUERY})
    print(f"[photo] Openverse {query!r}: усього {data.get('result_count')}")
    return [{"source": f"Openverse / {i.get('source')}", "title": clean(i.get("title"), 200), "url": i.get("url"),
             "page": i.get("foreign_landing_url"), "width": i.get("width"), "height": i.get("height"),
             "license": f"{i.get('license', '')} {i.get('license_version') or ''}".strip().upper(),
             "author": clean(i.get("creator"), 120),
             "tags": [t.get("name") for t in (i.get("tags") or [])][:10]} for i in data.get("results", [])
            if (i.get("filetype") or "jpg").lower() in ("jpg", "jpeg", "png")]


def main() -> None:
    task = json.loads((HERE / "queries.json").read_text(encoding="utf-8"))
    items = [{"q": q} if isinstance(q, str) else dict(q) for q in task.get("queries", [])][:MAX_QUERIES]
    results = [{"q": i["q"], "type": i.get("type", "bitmap"), "commons": [], "openverse": [], "errors": []}
               for i in items]

    # Commons: по колу, доки всі запити не виконано або не вийшов час. Не більше 3 водночас —
    # межа, яку дозволяє Wikimedia.
    waiting, errors, deadline, pause = list(range(len(results))), {}, time.time() + BUDGET, 2.0

    def attempt(n: int) -> float | None:
        """None — виконано, інакше скільки секунд просить зачекати сервер."""
        try:
            results[n]["commons"] = commons(results[n]["q"], results[n]["type"])
            return None
        except Retry as exc:
            errors[n] = f"Commons: {exc}"
            return exc.after
        finally:
            time.sleep(1)

    with ThreadPoolExecutor(3) as pool:
        while waiting and time.time() < deadline:
            answers = dict(zip(waiting, pool.map(attempt, waiting)))
            waiting = [n for n, after in answers.items() if after is not None]
            if waiting:
                asked = max(answers[n] for n in waiting)
                time.sleep(min(max(pause, asked), 30, max(0, deadline - time.time())))
                pause = min(pause * 1.5, 10)
    for n in waiting:
        results[n]["errors"].append(errors.get(n, "Commons: не вистачило часу"))

    for result in [r for r in results if r["type"] == "bitmap" and "incategory:" not in r["q"]][:OPENVERSE_QUERIES]:
        try:
            result["openverse"] = openverse(result["q"])
        except Retry as exc:
            result["errors"].append(f"Openverse: {exc}")
            if "429" in str(exc):
                break  # добовий ліміт адреси вичерпано
        time.sleep(1)

    done = len(results) - len(waiting)
    output = {"request": task.get("request"), "commons_ok": done, "commons_failed": len(waiting), "results": results}
    (HERE / "results.json").write_text(json.dumps(output, ensure_ascii=False, indent=1) + "\n", encoding="utf-8")
    print(f"[photo] Commons: {done} з {len(results)} запитів")
    for r in results:
        print(f"[photo] {r['q']!r} ({r['type']}): Commons {len(r['commons'])}, Openverse {len(r['openverse'])} {r['errors'] or ''}")


if __name__ == "__main__":
    main()
