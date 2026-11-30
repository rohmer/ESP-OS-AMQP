"""Check redistributable component metadata and the shipped documentation links."""
import json
from pathlib import Path
import re


def main():
    root = Path(__file__).resolve().parents[1]
    metadata = json.loads((root / "SPECIFICATION.json").read_text(encoding="utf-8"))
    assert metadata["protocol"] == "AMQP 0-9-1"
    assert "Original ESP-OS" in metadata["implementation"]
    assert len(metadata["references"]) >= 2
    for reference in metadata["references"]:
        assert reference["url"].startswith("https://")
        if "sha256" in reference:
            assert re.fullmatch("[0-9a-f]{64}", reference["sha256"])
    assert sum("sha256" in reference for reference in metadata["references"]) >= 2
    assert "MIT License" in (root / "LICENSE.md").read_text(encoding="utf-8")
    checked = 0
    visited = set()
    documents = [root / "README.md", root / "tests/README.md"]
    while documents:
        document = documents.pop().resolve()
        if document in visited:
            continue
        visited.add(document)
        for target in re.findall(r"\[[^\]]+\]\(([^)]+)\)", document.read_text(encoding="utf-8")):
            if "://" in target or target.startswith("#"):
                continue
            destination = (document.parent / target.split("#", 1)[0]).resolve()
            assert destination.exists(), (document, target)
            if destination.suffix.lower() == ".md":
                documents.append(destination)
            checked += 1
    print(f"AMQP_PACKAGE_OK documentation_links={checked} documents={len(visited)} metadata=1 license=MIT")


if __name__ == "__main__":
    main()
