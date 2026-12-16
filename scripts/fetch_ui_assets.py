"""Cache public hero artwork and names for the offline-capable local UI."""

import hashlib
import json
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parents[1]
DEST = ROOT / "src/dotapulse/web/assets"
REPO = "https://api.github.com/repos/odota/dotaconstants/commits/master"
CDN = "https://cdn.cloudflare.steamstatic.com"


def main():
    DEST.joinpath("heroes").mkdir(parents=True, exist_ok=True)
    with httpx.Client(timeout=30, follow_redirects=False) as client:
        commit = client.get(REPO)
        commit.raise_for_status()
        revision = commit.json()["sha"]
        base = f"https://raw.githubusercontent.com/odota/dotaconstants/{revision}"
        response = client.get(base + "/build/heroes.json")
        response.raise_for_status()
        heroes = response.json()
        license_response = client.get(base + "/LICENSE")
        license_response.raise_for_status()

        def fetch(item):
            key, hero = item
            hero_id = int(key)
            relative = f"heroes/{hero_id}.png"
            source = CDN + hero["img"].rstrip("?")
            art = client.get(source)
            art.raise_for_status()
            if not art.content.startswith(b"\x89PNG\r\n\x1a\n"):
                raise ValueError(f"not a PNG: {hero_id}")
            DEST.joinpath(relative).write_bytes(art.content)
            return key, {
                "id": hero_id,
                "name": hero["localized_name"],
                "portrait": f"/assets/{relative}",
            }, {
                "path": relative,
                "source": source,
                "sha256": hashlib.sha256(art.content).hexdigest(),
            }

        with ThreadPoolExecutor(max_workers=6) as pool:
            rows = list(pool.map(fetch, heroes.items()))
    manifest = {key: value for key, value, _ in rows}
    provenance = {
        "metadata_source": base + "/build/heroes.json",
        "metadata_sha256": hashlib.sha256(response.content).hexdigest(),
        "metadata_license": "MIT; see attribution.md",
        "artwork_rights": "Dota 2 hero artwork belongs to Valve. MIT applies to metadata, not artwork.",
        "assets": [record for _, _, record in rows],
    }
    for name, value in (("heroes.json", manifest), ("provenance.json", provenance)):
        DEST.joinpath(name).write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n")
    DEST.joinpath("attribution.md").write_text(
        "# UI asset attribution\n\n"
        "Hero names and IDs: OpenDota dotaconstants, pinned in provenance.json.\n\n"
        "Hero portraits: Valve Dota 2, fetched unchanged from Steam's public CDN. "
        "They are used to identify heroes in this local educational dashboard; "
        "the metadata license does not license Valve artwork.\n\n"
        "## dotaconstants metadata license\n\n" + license_response.text
    )
    print(json.dumps({"heroes": len(rows), "revision": revision, "directory": str(DEST)}))


if __name__ == "__main__":
    main()
