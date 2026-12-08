import argparse
import asyncio
import json

from ingestion_pipeline.helpdesk_pipeline import DATASET_ID
from retrieval_pipeline.document_sections import (
    DEMO_REQUEST_IDS,
    connect_database,
    decode_object,
    read_lob,
)
from retrieval_pipeline.helpdesk_retrieval import investigate_request


VERSION = 2
POLICY_EXCERPTS = {
    ("A", 1): "Unused service credits expire 30 calendar days after they are issued.",
    ("A", 2): "Refund requests are reviewed within 2 business days.",
    ("A", 3): "Billing support is available weekdays, 9 a.m. to 5 p.m. IST.",
    ("B", 1): "Unused service credits expire 90 calendar days after they are issued.",
    ("B", 2): "Refund requests are reviewed within 5 business days.",
    ("B", 3): "Billing support is available 24/7.",
}


def ensure_request_log(cursor):
    cursor.execute("""
        SELECT COUNT(*)
        FROM user_tables
        WHERE table_name = :table_name
    """, table_name="TENANT_DEMO_REQUEST_LOG")
    if cursor.fetchone()[0]:
        return

    cursor.execute("""
        CREATE TABLE TENANT_DEMO_REQUEST_LOG (
            request_id VARCHAR2(64) PRIMARY KEY,
            trace_json CLOB NOT NULL,
            CONSTRAINT tenant_demo_trace_json
                CHECK (trace_json IS JSON)
        )
    """)


def build_demo_traces(policies):
    expected_pages = {
        (f"CREDIT_POLICY_{tenant}", VERSION, page)
        for tenant, page in POLICY_EXCERPTS
    }
    if set(policies) != expected_pages:
        raise RuntimeError("Verify both version-2 documents and all six chunks first.")

    chunk_by_page = {}
    for (tenant, page), excerpt in POLICY_EXCERPTS.items():
        chunk_id, text = policies[f"CREDIT_POLICY_{tenant}", VERSION, page]
        if excerpt not in text:
            raise RuntimeError(f"Policy text mismatch for Tenant {tenant}, page {page}.")
        chunk_by_page[tenant, page] = chunk_id

    def ids(pages):
        return None if pages is None else [chunk_by_page[page] for page in pages]

    def trace(tenant, filter_record, retrieved, context, excerpt_page):
        return {
            "recorded_at": "2026-01-01T00:00:00Z",
            "authenticated_tenant": f"TENANT_{tenant}",
            "authorized_tenant_scope": [f"TENANT_{tenant}"],
            "effective_filter": filter_record,
            "retrieved_chunk_ids": ids(retrieved),
            "model_context_chunk_ids": ids(context),
            "disputed_excerpt": POLICY_EXCERPTS[excerpt_page],
        }

    a1, a2, a3 = ("A", 1), ("A", 2), ("A", 3)
    b1, b2, b3 = ("B", 1), ("B", 2), ("B", 3)
    unscoped = {"tenant_scope": None}
    tenant_a_only = {"tenant_scope": ["TENANT_A"]}
    return {
        "demo-leak-001": trace("A", unscoped, [a1, b1], [b1], b1),
        "demo-isolated-001": trace("A", tenant_a_only, [a1], [a1], a1),
        "demo-incomplete-001": trace("A", None, None, None, b1),
        "demo-retrieved-only-001": trace("A", unscoped, [a1, b1], [a1], a1),
        "demo-context-001": trace("A", tenant_a_only, [a2], [b2], b2),
        "demo-reverse-001": trace("B", unscoped, [b3, a3], [a3], a3),
        "demo-missing-context-001": trace("A", unscoped, [a3, b3], None, b3),
        "demo-unmatched-excerpt-001": trace("A", unscoped, [a2, b2], [b2], b1),
    }


def seed_demo_traces():
    with connect_database() as connection, connection.cursor() as cursor:
        cursor.execute("""
            SELECT USER, SYS_CONTEXT('USERENV', 'CON_NAME') FROM dual
        """)
        if cursor.fetchone() != ("IT_SUPPORT_WORKSHOP", "FREEPDB1"):
            raise RuntimeError("Use IT_SUPPORT_WORKSHOP in FREEPDB1.")

        cursor.execute("""
            SELECT id, text, metadata FROM TENANT_DEMO_EMBEDDINGS
            WHERE JSON_VALUE(metadata, '$.demo_dataset_id') = :dataset_id
        """, dataset_id=DATASET_ID)
        policies = {}
        for chunk_id, text, metadata in cursor:
            record = decode_object(metadata)
            key = record["document_id"], record["document_version"], record["page_number"]
            if key in policies:
                raise RuntimeError(f"Expected one chunk per demo page: {key}.")
            policies[key] = chunk_id, read_lob(text)

        traces = build_demo_traces(policies)
        if set(traces) != set(DEMO_REQUEST_IDS):
            raise RuntimeError("The demo traces and allowed request IDs disagree.")

        ensure_request_log(cursor)
        cursor.execute("""
            LOCK TABLE TENANT_DEMO_REQUEST_LOG IN EXCLUSIVE MODE NOWAIT
        """)
        for request_id, trace in traces.items():
            cursor.execute("""
                SELECT trace_json FROM TENANT_DEMO_REQUEST_LOG
                WHERE request_id = :request_id
            """, request_id=request_id)
            existing = cursor.fetchone()
            if existing is not None:
                if decode_object(existing[0]) != trace:
                    raise RuntimeError(f"Existing trace disagrees with fixtures: {request_id}")
                continue
            cursor.execute("""
                INSERT INTO TENANT_DEMO_REQUEST_LOG (request_id, trace_json)
                VALUES (:request_id, :trace_json)
            """, request_id=request_id, trace_json=json.dumps(trace))

        connection.commit()

    print("Verified recorded demo requests:")
    for request_id in traces:
        print(request_id)


async def main():
    parser = argparse.ArgumentParser(
        description="Load or investigate recorded two-tenant demo requests."
    )
    actions = parser.add_mutually_exclusive_group(required=True)
    actions.add_argument("--seed-demo", action="store_true")
    actions.add_argument("--request-id", choices=DEMO_REQUEST_IDS)
    args = parser.parse_args()

    if args.seed_demo:
        seed_demo_traces()
    else:
        finding = await investigate_request(args.request_id)
        print(json.dumps(finding, indent=2))


if __name__ == "__main__":
    asyncio.run(main())
