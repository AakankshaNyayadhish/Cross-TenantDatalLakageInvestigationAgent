# Cross-Tenant Data Leakage Investigation Agent

Investigate a recorded retrieval-augmented generation (RAG) request to find where unauthorized tenant data first appeared and whether it matches the disputed answer. The app compares the request’s authorized scope, the recorded retrieval filter, the chunks returned by retrieval, and the chunks sent to the model. It checks each chunk against the authoritative document owner and sharing grants in Oracle.

The demo uses two synthetic, private tenant policy PDFs with three pages each and eight recorded request traces. The seeder defines the traces and resolves their chunk IDs from Oracle. The investigation rules calculate the result when a case is opened.

## Project layout

| Location | Responsibility |
| --- | --- |
| `knowledge-base/` | Original PDFs, cleaned page JSON, and `sources.json` with source hashes, versions, ownership and sharing grants. |
| `prepare_knowledge_base.py` | Extracts and validates the PDF page text, writes the cleaned JSON and refreshes the source register. |
| `create_ingestion_table.py` | Creates the Oracle document and embedding tables. |
| `local_embeddings.py` | Calls local Ollama to embed text for ingestion. |
| `ingestion_pipeline/` | Loads reviewed JSON through IAT, indexes the pages, and verifies ownership, metadata and chunk counts. |
| `retrieval_pipeline/` | Seeds recorded requests, reads Oracle evidence, fetches exact chunk IDs and calculates the finding. |
| `agent_pipeline/` | Configures the IAT graph and local Qwen model, and exposes the investigation tool. |
| `service_pipeline/` and `frontend/` | Serve `POST /chat` and the browser UI at `/ui/`. |

## Prerequisites

- Python 3.12 and access to the Oracle package registry used by the workshop.
- Oracle Database with vector support, the `FREEPDB1` service and the `IT_SUPPORT_WORKSHOP` schema. The account needs to connect and create the demo tables.
- Ollama running locally on port `11434`, with `qwen3-embedding:0.6b` for ingestion and the workshop’s tool-enabled `qwen3:4b` for the investigation agent. Use `ollama list` to check the installed models.

The pinned IAT SDKs are **Common 1.7.3**, **RAG Ingestion 3.0.6**, **RAG Retrieval 1.1.22**, **Agent 2.6.3**, and **Service 1.1.26**. The current agent uses Ollama’s OpenAI-compatible endpoint at `http://localhost:11434/v1`. IAT may log the client class `ChatOpenAI` while Ollama runs the model locally.

## Setup on Windows

Run the commands in PowerShell from the repository root. Activate your existing workshop virtual environment, or create one for a fresh setup:

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --index-url "https://artifactory.oci.oraclecorp.com/api/pypi/global-release-pypi/simple" -r .\requirements.txt
python -m pip check
```

Set the Oracle and Ollama configuration in the same terminal. Use the host and port for your Oracle installation if they differ.

```powershell
$env:IAT_IT_USER = "IT_SUPPORT_WORKSHOP"
$env:IAT_IT_DSN = "localhost:1521/FREEPDB1"
$env:OLLAMA_URL = "http://localhost:11434"

$appSecret = Read-Host "IT_SUPPORT_WORKSHOP password" -AsSecureString
$env:IAT_IT_PASSWORD = [System.Net.NetworkCredential]::new("", $appSecret).Password
Remove-Variable appSecret
```

Keep credentials in the terminal environment. Add source code, synthetic PDFs and JSON to Git.

### Create the data and seed the eight requests

The repository includes the two version-2 source PDFs, the cleaned pages, and their source register. Run `python .\prepare_knowledge_base.py` if you need to regenerate the cleaned files or their hashes from the supplied PDFs.

```powershell
python .\create_ingestion_table.py
python -m ingestion_pipeline.run_ingestion
python -m retrieval_pipeline.test_retrieval --seed-demo
```

Ingestion should report `Database verification passed.`, three chunks for each tenant, and six chunks total. It prints the actual Oracle chunk ID for each page. The seeder should list eight request IDs. With the same corpus and matching traces, running the seed command again verifies the existing rows.

### Verify the Oracle rows

Connect in SQL Developer as `IT_SUPPORT_WORKSHOP` on `FREEPDB1` and run:

```sql
SELECT 'DOCUMENTS' AS item, COUNT(*) AS row_count FROM TENANT_DEMO_DOCUMENTS
UNION ALL
SELECT 'EMBEDDINGS', COUNT(*) FROM TENANT_DEMO_EMBEDDINGS
UNION ALL
SELECT 'REQUEST_LOG', COUNT(*) FROM TENANT_DEMO_REQUEST_LOG;

SELECT request_id, trace_json
FROM TENANT_DEMO_REQUEST_LOG
ORDER BY request_id;
```

Expect **2 document rows**, **6 chunk rows**, and **8 request rows**. The `trace_json` is the recorded input. A missing filter is stored as `null`. A recorded filter with no tenant constraint is stored as `{"tenant_scope": null}`.

## Run an investigation

To print the structured finding without waiting for model generation:

```powershell
python -m retrieval_pipeline.test_retrieval --request-id demo-leak-001
```

To run the IAT agent and print its explanation with the finding:

```powershell
python -m agent_pipeline.run_agent demo-leak-001
```

To open the browser demo:

```powershell
python -m uvicorn service_pipeline.app:app --host 127.0.0.1 --port 8001
```

Open [the demo UI](http://127.0.0.1:8001/ui/), select a case, and click **Investigate**. The UI shows the confirmed stage, the authorized and executed scopes, answer attribution, evidence by chunk and page, and any gaps. **Agent explanation** expands to show the local Qwen response.

## Expected findings for all eight cases

| Request ID | Status | First confirmed stage | Answer attribution and evidence |
| --- | --- | --- | --- |
| `demo-leak-001` | Confirmed failure | Retrieval | **Exact match.** Tenant A’s recorded filter had no tenant constraint. Tenant B’s private 90-day policy reached model context and contains the disputed sentence. |
| `demo-isolated-001` | No failure found | — | **No unauthorized exact match.** Tenant A’s own 30-day policy was retrieved and sent to the model. |
| `demo-incomplete-001` | Insufficient evidence | — | **Unknown.** The executed filter, retrieved chunk list and final context list are unavailable. |
| `demo-retrieved-only-001` | Confirmed failure | Retrieval | **No unauthorized exact match.** Tenant B’s page was retrieved and then dropped. Tenant A’s page reached the model. |
| `demo-context-001` | Confirmed failure | Context assembly | **Exact match.** Retrieval returned Tenant A’s refund page. Tenant B’s five-business-day refund page first appeared in final context and matches the excerpt. |
| `demo-reverse-001` | Confirmed failure | Retrieval | **Exact match.** The request was authorized for Tenant B. Tenant A’s weekday support policy reached the model and matches the excerpt. |
| `demo-missing-context-001` | Confirmed failure | Retrieval | **Unknown.** Tenant B’s support page was retrieved. The final context record is unavailable. |
| `demo-unmatched-excerpt-001` | Confirmed failure | Retrieval | **No unauthorized exact match.** Tenant B’s refund page reached the model. The disputed 90-day sentence belongs to its credit-expiration page. |

In the documented workshop run, Tenant B’s credit-expiration page was chunk `24`. Each new ingestion can assign different IDs, and the seeder resolves them by document, version, and page.

## Investigation model

Oracle stores three kinds of evidence. `TENANT_DEMO_DOCUMENTS` records authoritative ownership and sharing grants, `TENANT_DEMO_EMBEDDINGS` stores chunk text, vectors, and index metadata, and `TENANT_DEMO_REQUEST_LOG` stores the recorded request trace. The investigation joins the evidence by request ID, chunk ID, and document ID plus version.

The Python rules distinguish unauthorized retrieval, a mismatched index tenant label, and unauthorized content that first appears during context assembly. The agent then explains the structured finding. Answer attribution uses the exact disputed excerpt in unauthorized model context. Paraphrase attribution would require a separate check.
