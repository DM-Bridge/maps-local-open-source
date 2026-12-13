from collections import OrderedDict
from contextlib import asynccontextmanager
from hashlib import sha256
from pathlib import Path
from threading import Lock
from typing import Annotated, Literal
from uuid import UUID
import gzip
import json
import os
import unicodedata

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field
import psycopg
from psycopg.rows import dict_row
from sentence_transformers import SentenceTransformer


ROOT = Path(__file__).parent
MODEL = os.environ.get("MAPS_EMBEDDING_MODEL", "intfloat/multilingual-e5-small")
REVISION = os.environ.get("MAPS_EMBEDDING_REVISION", "") or None
PREFIXES = os.environ.get("MAPS_EMBEDDING_E5_PREFIXES", "true").lower() == "true"
PROJECT_EDITION = "maps-project-standard-v1"
Kind = Literal["standard_word", "standard_term"]
SearchText = Annotated[str, Field(max_length=900)]
Name = Annotated[str, Field(min_length=1, max_length=128)]
FIELDS = "reference_id,reference_type,label,aliases,definition,catalog_version,reference_version,domain_reference_id,domain_name"
UPSERT = """
INSERT INTO reference_entry VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::vector)
ON CONFLICT (reference_id) DO UPDATE SET
 label=EXCLUDED.label, aliases=EXCLUDED.aliases, definition=EXCLUDED.definition,
 physical_name=EXCLUDED.physical_name, data_type=EXCLUDED.data_type,
 normalized_names=EXCLUDED.normalized_names, searchable=EXCLUDED.searchable, embedding=EXCLUDED.embedding
WHERE reference_entry.customer_id=EXCLUDED.customer_id
"""


class PublicQuery(BaseModel):
    kind: Kind
    query: SearchText = ""
    skip: int = Field(0, ge=0, le=100_000)
    top: int = Field(8, ge=1, le=100)
    exact: list[Name] | None = Field(None, max_length=100)
    ids: list[Name] | None = Field(None, max_length=100)


class CatalogColumn(BaseModel):
    key: Name
    concept: Name
    query: SearchText


class PublicBatch(BaseModel):
    columns: list[CatalogColumn] = Field(max_length=100)


class ProjectEntry(BaseModel):
    id: UUID
    companyId: UUID
    kind: Kind
    label: Name
    physicalName: Name
    dataType: Name


class ProjectIndex(BaseModel):
    rows: list[ProjectEntry] = Field(max_length=100)


class ProjectLookup(BaseModel):
    queries: list[Name] = Field(max_length=64)
    companies: list[UUID]


class MappingLookup(BaseModel):
    queries: list[SearchText] = Field(max_length=128)
    companyId: UUID | None = None


def connect():
    return psycopg.connect(
        host=os.environ["MAPS_SEARCH_DB_HOST"], dbname=os.environ["MAPS_SEARCH_DB_NAME"],
        user=os.environ["MAPS_SEARCH_DB_USER"], password=os.environ["MAPS_SEARCH_DB_PASSWORD"],
        connect_timeout=5, options="-c statement_timeout=20000 -c pg_trgm.word_similarity_threshold=0.35",
        row_factory=dict_row,
    )


def comparable(text):
    return "".join(unicodedata.normalize("NFKC", text).upper().split())


def lexical(text):
    text = unicodedata.normalize("NFKC", text).lower()
    return " ".join("".join(c if c.isalnum() else " " for c in text).split())


class Encoder:
    def __init__(self):
        self.model = SentenceTransformer(MODEL, revision=REVISION, device="cpu",
                                         local_files_only=True, trust_remote_code=False)
        self.lock = Lock()
        self.cache_lock = Lock()
        self.queries = OrderedDict()

    def encode(self, texts, prefix):
        if not texts:
            return []
        inputs = [prefix + text if PREFIXES else text for text in texts]
        with self.lock:
            vectors = self.model.encode(inputs, batch_size=32, normalize_embeddings=True, show_progress_bar=False)
        return [json.dumps(vector.tolist(), separators=(",", ":"), allow_nan=False) for vector in vectors]

    def query_vectors(self, texts):
        keys = [sha256(text.encode("utf-8")).digest() for text in texts]
        missing = {}
        vectors = {}
        with self.cache_lock:
            for key, text in zip(keys, texts, strict=True):
                if key in self.queries:
                    vectors[key] = self.queries[key]
                    self.queries.move_to_end(key)
                else:
                    missing[key] = text
        for key, vector in zip(missing, self.encode(list(missing.values()), "query: "), strict=True):
            vectors[key] = vector
        with self.cache_lock:
            for key in missing:
                self.queries[key] = vectors[key]
            while len(self.queries) > 256:
                self.queries.popitem(last=False)
        return [vectors[key] for key in keys]


def document_values(row):
    names = [row[3], *row[4]]
    passage = " ".join(dict.fromkeys([*names, *[value for value in [row[5], row[10], row[11]] if value]]))
    return (*row, list(dict.fromkeys(comparable(name) for name in names)), lexical(" ".join(names))), passage


def upsert(conn, encoder, rows):
    values = [document_values(row) for row in rows]
    embeddings = encoder.encode([passage for _, passage in values], "passage: ")
    with conn.cursor() as cursor:
        cursor.executemany(UPSERT, [(*fields, vector) for (fields, _), vector in zip(values, embeddings, strict=True)])
        return cursor.rowcount


def prepare_public(conn, encoder):
    compressed_terms = (ROOT / "PublicTerms.json.gz").read_bytes()
    compressed_words = (ROOT / "PublicWords.json.gz").read_bytes()
    terms = json.loads(gzip.decompress(compressed_terms))
    words = json.loads(gzip.decompress(compressed_words))
    catalog, edition = terms["catalog"], terms["version"]
    if (words["catalog"], words["version"]) != (catalog, edition):
        raise ValueError("Public catalog edition mismatch")
    fingerprint = sha256(compressed_terms + compressed_words + repr((MODEL, REVISION, PREFIXES, 1)).encode()).hexdigest()
    conn.execute("SELECT pg_advisory_xact_lock(6407381)")
    version = conn.execute("SELECT fingerprint FROM index_version WHERE name='public'").fetchone()
    if version and version["fingerprint"] == fingerprint:
        return
    conn.execute("DELETE FROM reference_entry WHERE customer_id IS NULL")
    public = [(ref, "standard_term", None, label, aliases, detail.get("definition"), catalog, edition,
               detail.get("domainReferenceId"), detail.get("domainName"), detail.get("physicalName"), detail.get("sqlType"))
              for ref, label, aliases, detail in terms["terms"]]
    public.extend((ref, "standard_word", None, label, aliases, definition, catalog, edition,
                   None, None, None, None) for ref, label, aliases, definition in words["words"])
    for start in range(0, len(public), 128):
        upsert(conn, encoder, public[start:start + 128])
    projects = conn.execute("""SELECT reference_id, reference_type, customer_id, label, aliases, definition,
        catalog_version, reference_version, domain_reference_id, domain_name, physical_name, data_type
        FROM reference_entry WHERE customer_id IS NOT NULL ORDER BY reference_id""").fetchall()
    for start in range(0, len(projects), 128):
        upsert(conn, encoder, [tuple(row.values()) for row in projects[start:start + 128]])
    conn.execute("INSERT INTO index_version VALUES ('public', %s) ON CONFLICT (name) DO UPDATE SET fingerprint=EXCLUDED.fingerprint",
                 (fingerprint,))


@asynccontextmanager
async def lifespan(application):
    encoder = Encoder()
    with connect() as conn:
        conn.execute((ROOT / "schema.sql").read_text(encoding="utf-8"))
    with connect() as conn:
        prepare_public(conn, encoder)
    application.state.encoder = encoder
    yield


app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)


@app.get("/health")
def health():
    with connect() as conn:
        conn.execute("SELECT 1 FROM index_version WHERE name='public'").fetchone()
    return {"status": "ok"}


def hybrid(conn, kind, customer, text, vector, skip, top):
    # The public and project scopes use separate indexable predicates.
    customer_filter = "customer_id IS NULL" if customer is None else "customer_id = %(customer)s::uuid"
    return conn.execute(f"""
        WITH scope AS NOT MATERIALIZED (
          SELECT * FROM reference_entry WHERE reference_type=%(kind)s AND {customer_filter}
        ), exact AS (
          SELECT reference_id FROM scope WHERE normalized_names @> ARRAY[%(exact)s]
        ), lexical_top AS (
          SELECT reference_id, word_similarity(%(lexical)s,searchable) AS similarity
          FROM scope WHERE %(lexical)s <%% searchable
          ORDER BY similarity DESC,reference_id LIMIT 100
        ), lexical AS (
          SELECT reference_id, row_number() OVER (ORDER BY similarity DESC,reference_id) AS rank FROM lexical_top
        ), semantic_top AS (
          SELECT reference_id, embedding <=> %(vector)s::vector AS distance
          FROM scope ORDER BY distance,reference_id LIMIT 100
        ), semantic AS (
          SELECT reference_id, row_number() OVER (ORDER BY distance,reference_id) AS rank FROM semantic_top
        ), signals AS (
          SELECT reference_id, 1.0 AS score FROM exact UNION ALL
          SELECT reference_id, 1.0 / (60 + rank) FROM lexical UNION ALL
          SELECT reference_id, 1.0 / (60 + rank) FROM semantic
        ), ranked AS (
          SELECT reference_id, SUM(score) AS rank FROM signals GROUP BY reference_id
        )
        SELECT {FIELDS}, COUNT(*) OVER() AS total FROM ranked JOIN scope USING(reference_id)
        ORDER BY ranked.rank DESC, reference_id OFFSET %(skip)s LIMIT %(top)s
    """, {"kind": kind, "customer": customer, "exact": comparable(text), "lexical": lexical(text),
          "vector": vector, "skip": skip, "top": top}).fetchall()


@app.post("/public/search")
def public_search(request: PublicQuery):
    with connect() as conn:
        if request.query.strip() and request.exact is None and request.ids is None:
            query = request.query.strip()
            vector = app.state.encoder.query_vectors([query])[0]
            return result(hybrid(conn, request.kind, None, query, vector, request.skip, request.top),
                          lambda: hybrid(conn, request.kind, None, query, vector, 0, 1))
        filters = "customer_id IS NULL AND reference_type=%(kind)s"
        if request.exact is not None:
            filters += " AND normalized_names && %(exact)s::text[]"
        if request.ids is not None:
            filters += " AND reference_id=ANY(%(ids)s::text[])"
        params = {"kind": request.kind, "exact": [comparable(item) for item in request.exact or []],
                  "ids": request.ids, "skip": request.skip, "top": request.top}
        total = conn.execute(f"SELECT count(*) AS total FROM reference_entry WHERE {filters}", params).fetchone()["total"]
        rows = conn.execute(f"SELECT {FIELDS} FROM reference_entry WHERE {filters} ORDER BY label,reference_id "
                            "OFFSET %(skip)s LIMIT %(top)s", params).fetchall()
        return {"rows": rows, "total": total}


def result(rows, first_page):
    first = rows or first_page()
    total = first[0]["total"] if first else 0
    for row in rows:
        del row["total"]
    return {"rows": rows, "total": total}


@app.post("/public/batch")
def public_batch(request: PublicBatch):
    with connect() as conn:
        terms = {}
        missing = []
        for column in request.columns:
            rows = conn.execute(f"""SELECT {FIELDS} FROM reference_entry WHERE customer_id IS NULL
                AND reference_type='standard_term' AND normalized_names @> ARRAY[%s]
                ORDER BY label,reference_id LIMIT 8""", (comparable(column.concept),)).fetchall()
            if rows:
                terms[column.key] = rows
            else:
                missing.append(column)
        vectors = app.state.encoder.query_vectors([column.query for column in missing])
        for column, vector in zip(missing, vectors, strict=True):
            terms[column.key] = hybrid(conn, "standard_term", None, column.query, vector, 0, 8)
    return {"entries": [{"key": column.key, "rows": terms[column.key]} for column in request.columns]}


@app.post("/project/index")
def project_index(request: ProjectIndex):
    rows = [(f"maps-project-{item.id.hex}", item.kind, item.companyId, item.label, [item.physicalName],
             None, PROJECT_EDITION, PROJECT_EDITION, None, None, item.physicalName, item.dataType)
            for item in request.rows]
    with connect() as conn:
        if rows and upsert(conn, app.state.encoder, rows) != len(rows):
            raise HTTPException(409, "project_scope_conflict")
    return {"ids": [item.id for item in request.rows]}


@app.post("/project/matches")
def project_matches(request: ProjectLookup):
    with connect() as conn:
        rows = conn.execute("""SELECT reference_id FROM reference_entry
            WHERE customer_id=ANY(%s::uuid[]) AND normalized_names && %s::text[]""",
            (request.companies, [comparable(item) for item in request.queries])).fetchall()
    return {"ids": [UUID(row["reference_id"].removeprefix("maps-project-")) for row in rows]}


@app.post("/mapping/context")
def mapping_context(request: MappingLookup):
    queries = list(dict.fromkeys(query.strip() for query in request.queries if query.strip()))
    vectors = app.state.encoder.query_vectors(queries)
    with connect() as conn:
        return {"entries": [{"query": query, "public": hybrid(conn, "standard_term", None, query, vector, 0, 2),
                              "project": hybrid(conn, "standard_term", request.companyId, query, vector, 0, 2)
                              if request.companyId else []} for query, vector in zip(queries, vectors, strict=True)]}
