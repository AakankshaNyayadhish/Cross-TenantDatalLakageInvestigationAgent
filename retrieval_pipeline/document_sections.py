import json
import os

import oracledb


DEMO_REQUEST_IDS = (
    "demo-leak-001",
    "demo-isolated-001",
    "demo-incomplete-001",
    "demo-retrieved-only-001",
    "demo-context-001",
    "demo-reverse-001",
    "demo-missing-context-001",
    "demo-unmatched-excerpt-001",
)


def read_lob(value):
    return value.read() if hasattr(value, "read") else value


def decode_json(value):
    value = read_lob(value)
    if isinstance(value, (str, bytes, bytearray)):
        return json.loads(value)
    return value


def decode_object(value):
    value = decode_json(value)
    if not isinstance(value, dict):
        raise ValueError("Expected a JSON object.")
    return value


def connect_database():
    for name in ("IAT_IT_USER", "IAT_IT_PASSWORD", "IAT_IT_DSN"):
        if not os.environ.get(name):
            raise RuntimeError(f"Missing environment variable: {name}")

    if os.environ["IAT_IT_USER"].upper() != "IT_SUPPORT_WORKSHOP":
        raise RuntimeError("Use the IT_SUPPORT_WORKSHOP database user.")

    return oracledb.connect(
        user=os.environ["IAT_IT_USER"],
        password=os.environ["IAT_IT_PASSWORD"],
        dsn=os.environ["IAT_IT_DSN"],
    )


def read_trace(request_id):
    if request_id not in DEMO_REQUEST_IDS:
        return None

    with connect_database() as connection, connection.cursor() as cursor:
        cursor.execute("""
            SELECT trace_json
            FROM TENANT_DEMO_REQUEST_LOG
            WHERE request_id = :request_id
        """, request_id=request_id)
        row = cursor.fetchone()
        return decode_object(row[0]) if row else None


def read_document_ownership(document_keys):
    if not document_keys:
        return {}

    documents = {}
    with connect_database() as connection, connection.cursor() as cursor:
        for document_id, version in document_keys:
            cursor.execute("""
                SELECT owner_tenant_id, sharing_grants, source_reference
                FROM TENANT_DEMO_DOCUMENTS
                WHERE document_id = :document_id AND document_version = :version
            """, document_id=document_id, version=version)
            row = cursor.fetchone()
            if row:
                owner, grants, reference = row
                documents[(document_id, version)] = {
                    "owner_tenant_id": owner,
                    "sharing_grants": decode_json(grants),
                    "source_reference": reference,
                }

    return documents
