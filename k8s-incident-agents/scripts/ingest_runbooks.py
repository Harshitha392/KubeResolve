import re
from pathlib import Path
from uuid import NAMESPACE_URL, uuid5

from qdrant_client.models import PointStruct

from shared.vectorstore import embed, ensure_collection, get_vectorstore


def split_markdown_sections(text: str) -> list[tuple[str, str]]:
    sections = []
    current_section = "Overview"
    current = []

    for line in text.splitlines():
        heading = re.match(r"^##\s+(.+?)\s*$", line)
        if heading:
            if current:
                sections.append((current_section, "\n".join(current).strip()))
            current_section = heading.group(1).strip()
            current = []
        else:
            current.append(line)

    if current:
        sections.append((current_section, "\n".join(current).strip()))
    return [(section, body) for section, body in sections if body]


def split_text(text: str, chunk_size: int = 800, overlap: int = 100) -> list[str]:
    if len(text) <= chunk_size:
        return [text]
    chunks = []
    start = 0
    while start < len(text):
        end = min(start + chunk_size, len(text))
        chunks.append(text[start:end])
        if end == len(text):
            break
        start = end - overlap
    return chunks


def ingest(runbooks_dir: str = "runbooks") -> int:
    client = get_vectorstore()
    points = []

    for path in sorted(Path(runbooks_dir).glob("*.md")):
        text = path.read_text(encoding="utf-8")
        source = path.stem
        for section, body in split_markdown_sections(text):
            for index, chunk in enumerate(split_text(body)):
                vector = embed(chunk)
                ensure_collection(client, len(vector))
                point_key = f"{source}::{section}::{index}"
                points.append(PointStruct(
                    id=str(uuid5(NAMESPACE_URL, point_key)),
                    vector=vector,
                    payload={
                        "source": source,
                        "section": section,
                        "chunk": index,
                        "text": chunk,
                    },
                ))

    if not points:
        raise RuntimeError("No runbook chunks found; check the runbooks directory")
    client.upsert(collection_name="k8s_runbooks", points=points)
    return len(points)


if __name__ == "__main__":
    print(f"Ingested {ingest()} runbook chunks")
