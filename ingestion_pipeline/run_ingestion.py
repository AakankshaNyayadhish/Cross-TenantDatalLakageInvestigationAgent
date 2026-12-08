import asyncio
import json
import os
from collections import Counter
from types import SimpleNamespace

import oracledb

from ingestion_pipeline.helpdesk_pipeline import (
    CLEANED,
    DATASET_ID,
    KB,
    ROOT,
    TenantIngestionPipeline,
    parse_reviewed_document,
    read_sources,
)


EXPECTED_OWNERS = {
    ("CREDIT_POLICY_A", 2): "TENANT_A",
    ("CREDIT_POLICY_B", 2): "TENANT_B",
}

EXPECTED_COUNTS = {
    "CREDIT_POLICY_A": 3,
    "CREDIT_POLICY_B": 3,
}


def connect_database():
    return oracledb.connect(
        user=os.environ["IAT_IT_USER"],
        password=os.environ["IAT_IT_PASSWORD"],
        dsn=os.environ["IAT_IT_DSN"],
    )


def check_destination(cursor):
    cursor.execute("""
        SELECT USER, SYS_CONTEXT('USERENV', 'CON_NAME')
        FROM dual
    """)
    user, container = cursor.fetchone()

    print("Connected user:", user)
    print("Container:", container)

    if user != "IT_SUPPORT_WORKSHOP" or container != "FREEPDB1":
        raise RuntimeError("Use IT_SUPPORT_WORKSHOP in FREEPDB1.")


def read_lob(value):
    return value.read() if hasattr(value, "read") else value

def decode_json(value):
    value = read_lob(value)
    if isinstance(value, (str, bytes, bytearray)):
        return json.loads(value)
    return value

def read_fixture_pages(sources):
    expected_owners = {
        (source["document_id"], source["document_version"]):
            source["owner_tenant_id"]
        for source in sources
    }
    if expected_owners != EXPECTED_OWNERS:
        raise ValueError("The source register must contain both demo documents.")

    expected_files = {
        (KB / source["ingestion_file"]).resolve()
        for source in sources
    }
    if expected_files != set(CLEANED.glob("*.json")):
        raise ValueError("The cleaned folder does not match sources.json.")

    pages = {}
    for source in sources:
        key = (source["document_id"], source["document_version"])
        if (
            source["indexed_tenant_id"] != source["owner_tenant_id"]
            or source["sharing_grants"] != []
            or source["retained_pages"] != [1, 2, 3]
        ):
            raise ValueError(f"Unexpected tenant or page settings for {key}.")

        path = (KB / source["ingestion_file"]).resolve()
        document = parse_reviewed_document(SimpleNamespace(
            id=source["document_id"],
            metadata={"path": str(path)},
            content=path.read_bytes(),
        ))
        for structure in document.structures:
            page_key = (*key, structure.metadata["page_number"])
            pages[page_key] = structure.content.strip()

    return pages


def verify_ingestion(cursor, sources, pages):
    expected = {
        (source["document_id"], source["document_version"]): (
            source["owner_tenant_id"],
            source["sharing_grants"],
            source["source_reference"],
        )
        for source in sources
    }
    cursor.execute("""
        SELECT document_id, document_version, owner_tenant_id,
               sharing_grants, source_reference
        FROM TENANT_DEMO_DOCUMENTS
    """)
    documents = {
        (document_id, version): (owner, decode_json(grants), reference)
        for document_id, version, owner, grants, reference in cursor
    }
    if documents != expected:
        raise RuntimeError("Stored ownership records do not match the fixtures.")

    cursor.execute("""
        SELECT id, text, metadata, VECTOR_DIMENSION_COUNT(embedding)
        FROM TENANT_DEMO_EMBEDDINGS
        ORDER BY id
    """)
    counts = Counter()
    chunks = {}
    for chunk_id, text, metadata, dimensions in cursor:
        metadata = decode_json(metadata)
        document_key = (metadata["document_id"], metadata["document_version"])
        key = (*document_key, metadata["page_number"])
        if key not in pages or key in chunks:
            raise RuntimeError(f"Unexpected or duplicate chunk for {key}.")

        owner, _, reference = documents[document_key]
        if (
            metadata["demo_dataset_id"] != DATASET_ID
            or metadata["indexed_tenant_id"] != owner
            or metadata["source_reference"] != reference
            or read_lob(text).strip() != pages[key]
            or dimensions != 1024
        ):
            raise RuntimeError(f"Stored chunk verification failed for {key}.")

        counts[document_key[0]] += 1
        chunks[key] = chunk_id

    if dict(counts) != EXPECTED_COUNTS:
        raise RuntimeError(f"Unexpected stored chunk counts: {dict(counts)}")

    return chunks


def remove_incomplete_chunks(cursor):
    cursor.execute("""
        SELECT COUNT(*)
        FROM TENANT_DEMO_EMBEDDINGS
        WHERE NVL(JSON_VALUE(metadata, '$.demo_dataset_id'), 'UNKNOWN')
            <> :dataset_id
    """, dataset_id=DATASET_ID)
    if cursor.fetchone()[0]:
        raise RuntimeError("The demo table contains rows from another dataset.")

    cursor.execute("""
        DELETE FROM TENANT_DEMO_EMBEDDINGS
        WHERE JSON_VALUE(metadata, '$.demo_dataset_id') = :dataset_id
    """, dataset_id=DATASET_ID)


async def main():
    os.chdir(ROOT)

    for name in ("IAT_IT_USER", "IAT_IT_PASSWORD", "IAT_IT_DSN"):
        if not os.environ.get(name):
            raise RuntimeError(f"Missing environment variable: {name}")

    sources = read_sources()
    pages = read_fixture_pages(sources)

    with connect_database() as connection:
        with connection.cursor() as cursor:
            check_destination(cursor)

            # Serialize setup runs while the SDK uses its own connection.
            cursor.execute("""
                LOCK TABLE TENANT_DEMO_DOCUMENTS IN EXCLUSIVE MODE NOWAIT
            """)
            cursor.execute("SELECT COUNT(*) FROM TENANT_DEMO_DOCUMENTS")

            if cursor.fetchone()[0]:
                chunks = verify_ingestion(cursor, sources, pages)
                print("The demo corpus is already ingested.")
            else:
                # Recover rows from a previously interrupted setup. A completed
                # setup always has committed document records.
                remove_incomplete_chunks(cursor)
                cursor.execute("SAVEPOINT before_ingestion")

                try:
                    cursor.executemany("""
                        INSERT INTO TENANT_DEMO_DOCUMENTS (
                            document_id, document_version, owner_tenant_id,
                            sharing_grants, source_reference
                        ) VALUES (
                            :document_id, :document_version, :owner_tenant_id,
                            :sharing_grants, :source_reference
                        )
                    """, [
                        {
                            "document_id": source["document_id"],
                            "document_version": source["document_version"],
                            "owner_tenant_id": source["owner_tenant_id"],
                            "sharing_grants": json.dumps(source["sharing_grants"]),
                            "source_reference": source["source_reference"],
                        }
                        for source in sources
                    ])

                    toolkit = await (
                        TenantIngestionPipeline(
                            config_path=ROOT / "ingestion_pipeline" /
                            "ingestion_config.yaml"
                        )
                        .with_loader(source_name="reviewed_documents")
                        .with_parser()
                        .with_chunker()
                        .with_indexer()
                        .build()
                    )

                    print("Starting IAT ingestion...")
                    await toolkit.process_documents_in_batches()

                    print("Indexer statistics:", toolkit.indexer.stats)
                    if toolkit.indexer.stats["failed_chunks"]:
                        raise RuntimeError("Some chunks failed SDK indexing.")

                    chunks = verify_ingestion(cursor, sources, pages)
                except Exception:
                    cursor.execute("ROLLBACK TO SAVEPOINT before_ingestion")
                    remove_incomplete_chunks(cursor)
                    connection.commit()
                    raise

                connection.commit()

    print("Database verification passed.")
    for document_id, count in EXPECTED_COUNTS.items():
        print(f"{document_id}: {count} chunks")
    print("Total stored chunks:", len(chunks))
    for (document_id, version, page_number), chunk_id in sorted(chunks.items()):
        print(f"{document_id} v{version} page {page_number}: chunk_id={chunk_id}")


if __name__ == "__main__":
    asyncio.run(main())
