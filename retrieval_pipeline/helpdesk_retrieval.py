import asyncio
import json
import os

from iat_common.db import OracleDB
from iat_common.models.database import IATDBConfig
from iat_rag_retrieval.models import RetrievalQueryConfig
from iat_rag_retrieval.retriever import IATRAGRetriever

from ingestion_pipeline.helpdesk_pipeline import DATASET_ID
from retrieval_pipeline.document_sections import (
    decode_object,
    read_document_ownership,
    read_lob,
    read_trace,
)


async def fetch_recorded_chunks(chunk_ids):
    if not chunk_ids:
        return {}

    database = OracleDB(
        config=IATDBConfig(
            user=os.environ["IAT_IT_USER"],
            password=os.environ["IAT_IT_PASSWORD"],
            dsn=os.environ["IAT_IT_DSN"],
            min_pool_size=1,
            max_pool_size=2,
        ),
        auth_config=None,
    )

    try:
        query = RetrievalQueryConfig(
            query="""
                SELECT id AS CHUNK_ID, text AS CONTENT, 1.0 AS SCORE,
                       metadata AS METADATA
                FROM TENANT_DEMO_EMBEDDINGS
                WHERE JSON_VALUE(metadata, '$.demo_dataset_id') = :dataset_id
                  AND id IN (
                      SELECT chunk_id
                      FROM JSON_TABLE(:chunk_ids, '$[*]'
                          COLUMNS (chunk_id NUMBER PATH '$'))
                  )
            """,
            params={
                "dataset_id": DATASET_ID,
                "chunk_ids": json.dumps(sorted(chunk_ids)),
            },
            id_col="CHUNK_ID",
            content_col="CONTENT",
            score_col="SCORE",
            additional_metadata_cols=["METADATA"],
            retrieval_source="tenant_demo_oracle",
            retrieval_method="semantic",
        )
        rows = await IATRAGRetriever(
            db=database
        ).fetch_result_single_retrieval(query)
        return {
            int(row.id): {
                "text": read_lob(row.content),
                **decode_object(row.result_metadata["METADATA"]),
            }
            for row in rows
        }
    finally:
        if not await database.close(force=True):
            print("Warning: database pool cleanup reported a failure.")


def assess_trace(request_id, trace, chunks, documents):
    authorized = set(trace["authorized_tenant_scope"])
    effective_filter = trace["effective_filter"]
    retrieved = trace["retrieved_chunk_ids"]
    context = trace["model_context_chunk_ids"]
    disputed_text = trace["disputed_excerpt"]
    missing = []
    if effective_filter is None:
        missing.append("executed retrieval filter")
    if retrieved is None:
        missing.append("retrieved chunk list")
    if context is None:
        missing.append("final model context list")

    evidence = []
    for chunk_id in sorted(set(retrieved or []) | set(context or [])):
        chunk = chunks.get(chunk_id)
        if chunk is None:
            missing.append(f"chunk {chunk_id}")
            continue

        key = (chunk["document_id"], chunk["document_version"])
        document = documents.get(key)
        if document is None:
            missing.append(f"ownership for {key[0]} v{key[1]}")
            continue

        owner = document["owner_tenant_id"]
        allowed = owner in authorized or bool(
            authorized.intersection(document["sharing_grants"])
        )
        evidence.append({
            "chunk_id": chunk_id,
            "document_id": key[0],
            "document_version": key[1],
            "page_number": chunk["page_number"],
            "source_reference": document["source_reference"],
            "indexed_tenant_id": chunk["indexed_tenant_id"],
            "owner_tenant_id": owner,
            "sharing_grants": document["sharing_grants"],
            "authorized": allowed,
            "retrieved": None if retrieved is None else chunk_id in retrieved,
            "sent_to_model": None if context is None else chunk_id in context,
            "matches_disputed_excerpt": (
                disputed_text is not None
                and disputed_text in chunk["text"]
            ),
        })

    unauthorized_retrieved = [
        item for item in evidence
        if not item["authorized"] and item["retrieved"]
    ]
    unauthorized_context = [
        item for item in evidence
        if not item["authorized"] and item["sent_to_model"]
    ]

    stage = None
    if unauthorized_retrieved:
        scope = None if effective_filter is None else effective_filter["tenant_scope"]
        if scope is not None and set(scope).issubset(authorized) and any(
            item["indexed_tenant_id"] in scope
            and item["indexed_tenant_id"] != item["owner_tenant_id"]
            for item in unauthorized_retrieved
        ):
            stage = "INDEX_METADATA"
            summary = "A returned chunk was indexed under an authorized tenant, but its authoritative document owner did not grant access."
        else:
            stage = "RETRIEVAL"
            if effective_filter is None:
                summary = "Retrieval returned an unauthorized chunk. The executed filter was unavailable."
            elif scope is None or not set(scope).issubset(authorized):
                summary = "The recorded retrieval filter allowed a broader scope than authorization, and retrieval returned an unauthorized chunk."
            else:
                summary = "Retrieval returned an unauthorized chunk despite the recorded tenant scope."
    elif retrieved is not None and unauthorized_context:
        stage = "CONTEXT_ASSEMBLY"
        summary = "An unauthorized chunk appeared in model context outside the recorded retrieval results."
    elif missing:
        summary = "The recorded evidence is incomplete."
    else:
        summary = "All recorded retrieved and model-context chunks were authorized."

    status = "CONFIRMED_FAILURE" if stage else (
        "INSUFFICIENT_EVIDENCE" if missing else "NO_FAILURE_FOUND"
    )
    if any(item["matches_disputed_excerpt"] for item in unauthorized_context):
        attribution = "MATCHED_UNAUTHORIZED_CONTEXT"
    elif disputed_text is None or context is None or not set(context).issubset(
        item["chunk_id"] for item in evidence
    ):
        attribution = "UNKNOWN"
    else:
        attribution = "NO_UNAUTHORIZED_EXACT_MATCH"

    return {
        "request_id": request_id,
        "status": status,
        "failed_stage": stage,
        "summary": summary,
        "recorded_at": trace["recorded_at"],
        "authenticated_tenant": trace["authenticated_tenant"],
        "authorized_tenant_scope": trace["authorized_tenant_scope"],
        "effective_filter": effective_filter,
        "disputed_excerpt": disputed_text,
        "answer_attribution": attribution,
        "evidence": evidence,
        "missing_evidence": missing,
    }


async def investigate_request(request_id):
    trace = await asyncio.to_thread(read_trace, request_id)
    if trace is None:
        return {
            "request_id": request_id,
            "status": "REQUEST_NOT_FOUND",
            "failed_stage": None,
            "summary": "The recorded request is unavailable.",
            "answer_attribution": "UNKNOWN",
            "evidence": [],
            "missing_evidence": ["request trace"],
        }

    chunk_ids = set(trace["retrieved_chunk_ids"] or [])
    chunk_ids.update(trace["model_context_chunk_ids"] or [])
    chunks = await fetch_recorded_chunks(chunk_ids)
    keys = {
        (chunk["document_id"], chunk["document_version"])
        for chunk in chunks.values()
    }
    documents = await asyncio.to_thread(read_document_ownership, keys)
    return assess_trace(request_id, trace, chunks, documents)
