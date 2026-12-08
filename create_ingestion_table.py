import os

import oracledb


TABLES = {
    "TENANT_DEMO_DOCUMENTS": """
        CREATE TABLE TENANT_DEMO_DOCUMENTS (
            document_id VARCHAR2(128) NOT NULL,
            document_version NUMBER(10) NOT NULL,
            owner_tenant_id VARCHAR2(128) NOT NULL,
            sharing_grants CLOB NOT NULL,
            source_reference VARCHAR2(512) NOT NULL,
            CONSTRAINT tenant_demo_documents_pk
                PRIMARY KEY (document_id, document_version),
            CONSTRAINT tenant_demo_grants_json
                CHECK (sharing_grants IS JSON)
        )
    """,
    "TENANT_DEMO_EMBEDDINGS": """
        CREATE TABLE TENANT_DEMO_EMBEDDINGS (
            id NUMBER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            text CLOB NOT NULL,
            preserved_original_text CLOB,
            embedding VECTOR(1024, FLOAT32) NOT NULL,
            metadata CLOB NOT NULL,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            CONSTRAINT tenant_demo_metadata_json
                CHECK (metadata IS JSON)
        )
    """,
}


with oracledb.connect(
    user=os.environ["IAT_IT_USER"],
    password=os.environ["IAT_IT_PASSWORD"],
    dsn=os.environ["IAT_IT_DSN"],
) as connection:
    with connection.cursor() as cursor:
        cursor.execute("""
            SELECT USER, SYS_CONTEXT('USERENV', 'CON_NAME')
            FROM dual
        """)
        user, container = cursor.fetchone()

        print("Connected user:", user)
        print("Container:", container)

        if user != "IT_SUPPORT_WORKSHOP" or container != "FREEPDB1":
            raise RuntimeError(
                "Use the IT_SUPPORT_WORKSHOP connection in FREEPDB1."
            )

        for table_name, statement in TABLES.items():
            cursor.execute("""
                SELECT COUNT(*)
                FROM user_tables
                WHERE table_name = :table_name
            """, table_name=table_name)

            if cursor.fetchone()[0]:
                print("Table already exists:", table_name)
            else:
                cursor.execute(statement)
                print("Created:", table_name)
