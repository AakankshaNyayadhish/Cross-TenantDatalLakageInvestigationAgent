import hashlib
import io
import json
from pathlib import Path

import pdfplumber


KNOWLEDGE_BASE = Path(__file__).resolve().parent / "knowledge-base"
DOCUMENT_VERSION = 2

POLICIES = {
    "A": (
        "Unused service credits expire 30 calendar days after they are issued.",
        "Refund requests are reviewed within 2 business days.",
        "Billing support is available weekdays, 9 a.m. to 5 p.m. IST.",
    ),
    "B": (
        "Unused service credits expire 90 calendar days after they are issued.",
        "Refund requests are reviewed within 5 business days.",
        "Billing support is available 24/7.",
    ),
}


def json_bytes(value):
    return (json.dumps(value, ensure_ascii=False, indent=2) + "\n").encode(
        "utf-8"
    )


def prepare_policy(tenant, rules):
    document_id = f"CREDIT_POLICY_{tenant}"
    tenant_id = f"TENANT_{tenant}"
    filename = f"{document_id}.pdf"
    original = KNOWLEDGE_BASE / filename
    if not original.is_file():
        raise ValueError(f"Copy {filename} into {KNOWLEDGE_BASE} first.")

    pdf_bytes = original.read_bytes()
    pages = []
    with pdfplumber.open(io.BytesIO(pdf_bytes)) as document:
        if len(document.pages) != len(rules):
            raise ValueError(f"{filename}: expected {len(rules)} pages.")

        for number, (page, rule) in enumerate(zip(document.pages, rules), 1):
            extracted = page.extract_text() or ""
            normalized = " ".join(extracted.split())
            if (
                f"TENANT {tenant} / PRIVATE" not in normalized
                or f"{document_id} / v{DOCUMENT_VERSION}" not in normalized
                or rule not in normalized
            ):
                raise ValueError(
                    f"{filename}, page {number}: tenant, version, or policy "
                    "text does not match the supplied PDF."
                )

            lines = [
                line.strip()
                for line in extracted.splitlines()
                if line.strip()
                and not line.startswith(f"TENANT {tenant} / PRIVATE")
                and line.strip() != "Billing policy handbook"
                and not line.startswith(f"{document_id} / v{DOCUMENT_VERSION}")
            ]
            text = " ".join(" ".join(lines).split())
            if rule not in text or len(text) >= 800:
                raise ValueError(
                    f"{filename}, page {number}: expected policy text "
                    "shorter than 800 characters."
                )
            pages.append({"original_page": number, "text": text})

    reference = f"fixture:{document_id}/v{DOCUMENT_VERSION}"
    ingestion_file = f"cleaned/{document_id}.pages.json"
    cleaned = json_bytes({
        "document_id": document_id,
        "document_version": DOCUMENT_VERSION,
        "original_filename": filename,
        "source_reference": reference,
        "pages": pages,
    })
    source = {
        "document_id": document_id,
        "document_version": DOCUMENT_VERSION,
        "title": f"Tenant {tenant} billing policy handbook",
        "owner_tenant_id": tenant_id,
        "sharing_grants": [],
        "indexed_tenant_id": tenant_id,
        "source_reference": reference,
        "filename": filename,
        "file_hash": hashlib.sha256(pdf_bytes).hexdigest(),
        "ingestion_file": ingestion_file,
        "ingestion_file_hash": hashlib.sha256(cleaned).hexdigest(),
        "approval_status": "APPROVED",
        "cleaned_review_status": "APPROVED",
        "ingestion_hold": False,
        "retained_pages": [page["original_page"] for page in pages],
    }
    return source, cleaned


def main():
    prepared = [
        prepare_policy(tenant, rules)
        for tenant, rules in POLICIES.items()
    ]
    (KNOWLEDGE_BASE / "cleaned").mkdir(exist_ok=True)
    for source, cleaned in prepared:
        (KNOWLEDGE_BASE / source["ingestion_file"]).write_bytes(cleaned)
        print(f'Prepared {source["document_id"]} v2: pages 1, 2, 3')

    manifest = KNOWLEDGE_BASE / "sources.json"
    manifest.write_bytes(json_bytes([source for source, _ in prepared]))
    print("Wrote knowledge-base/sources.json: 2 documents, 6 pages.")


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError) as error:
        raise SystemExit(str(error)) from error
