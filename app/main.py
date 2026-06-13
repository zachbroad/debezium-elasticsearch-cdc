"""CRUD frontend for the catalog. Writes go only to Postgres — the app never
indexes anything. The /search page is the only Elasticsearch read path."""

import os

import psycopg
from elasticsearch import Elasticsearch
from fastapi import FastAPI, Form, Request
from fastapi.responses import RedirectResponse
from fastapi.templating import Jinja2Templates

POSTGRES_DSN = os.environ.get("POSTGRES_DSN", "postgresql://postgres:postgres@localhost:5432/catalog")
ELASTICSEARCH_URL = os.environ.get("ELASTICSEARCH_URL", "http://localhost:9200")

app = FastAPI()
templates = Jinja2Templates(directory="templates")
es = Elasticsearch(ELASTICSEARCH_URL)


def q(sql, params=(), fetch=True):
    with psycopg.connect(POSTGRES_DSN, autocommit=True) as conn, conn.cursor() as cur:
        cur.execute(sql, params)
        if fetch and cur.description:
            cols = [d.name for d in cur.description]
            return [dict(zip(cols, row)) for row in cur.fetchall()]
        return None


def redirect(url: str) -> RedirectResponse:
    return RedirectResponse(url, status_code=303)


@app.get("/")
def home():
    return redirect("/products")


# ---------- products ----------

@app.get("/products")
def products(request: Request):
    rows = q("""
        SELECT p.id, p.name, p.price, p.sale_price, b.name AS brand, c.name AS category,
               (SELECT count(*) FROM reviews r WHERE r.product_id = p.id) AS review_count
        FROM products p
        JOIN brands b ON b.id = p.brand_id
        LEFT JOIN categories c ON c.id = p.category_id
        ORDER BY p.id
    """)
    return templates.TemplateResponse(request, "products.html", {
        "products": rows,
        "brands": q("SELECT id, name FROM brands ORDER BY name"),
        "categories": q("SELECT id, name FROM categories ORDER BY name"),
    })


@app.post("/products/create")
def product_create(name: str = Form(), brand_id: int = Form(), category_id: int = Form(),
                   description: str = Form(""), price: float = Form(), sale_price: str = Form("")):
    q("INSERT INTO products (name, brand_id, category_id, description, price, sale_price) VALUES (%s,%s,%s,%s,%s,%s)",
      (name, brand_id, category_id, description, price, sale_price or None), fetch=False)
    return redirect("/products")


@app.get("/products/{pid}")
def product_detail(request: Request, pid: int):
    rows = q("SELECT * FROM products WHERE id = %s", (pid,))
    if not rows:
        return redirect("/products")
    return templates.TemplateResponse(request, "product.html", {
        "p": rows[0],
        "reviews": q("SELECT * FROM reviews WHERE product_id = %s ORDER BY id", (pid,)),
        "brands": q("SELECT id, name FROM brands ORDER BY name"),
        "categories": q("SELECT id, name FROM categories ORDER BY name"),
    })


@app.post("/products/{pid}/update")
def product_update(pid: int, name: str = Form(), brand_id: int = Form(), category_id: int = Form(),
                   description: str = Form(""), price: float = Form(), sale_price: str = Form("")):
    q("UPDATE products SET name=%s, brand_id=%s, category_id=%s, description=%s, price=%s, sale_price=%s WHERE id=%s",
      (name, brand_id, category_id, description, price, sale_price or None, pid), fetch=False)
    return redirect(f"/products/{pid}")


@app.post("/products/{pid}/delete")
def product_delete(pid: int):
    q("DELETE FROM products WHERE id = %s", (pid,), fetch=False)
    return redirect("/products")


# ---------- reviews ----------

@app.post("/products/{pid}/reviews")
def review_create(pid: int, rating: int = Form(), body: str = Form("")):
    q("INSERT INTO reviews (product_id, rating, body) VALUES (%s,%s,%s)", (pid, rating, body), fetch=False)
    return redirect(f"/products/{pid}")


@app.post("/reviews/{rid}/delete")
def review_delete(rid: int):
    rows = q("DELETE FROM reviews WHERE id = %s RETURNING product_id", (rid,))
    return redirect(f"/products/{rows[0]['product_id']}" if rows else "/products")


# ---------- brands ----------

@app.get("/brands")
def brands(request: Request):
    rows = q("""
        SELECT b.id, b.name, count(p.id) AS product_count
        FROM brands b LEFT JOIN products p ON p.brand_id = b.id
        GROUP BY b.id ORDER BY b.id
    """)
    return templates.TemplateResponse(request, "brands.html", {"brands": rows})


@app.post("/brands/create")
def brand_create(name: str = Form()):
    q("INSERT INTO brands (name) VALUES (%s)", (name,), fetch=False)
    return redirect("/brands")


@app.post("/brands/{bid}/rename")
def brand_rename(bid: int, name: str = Form()):
    q("UPDATE brands SET name = %s WHERE id = %s", (name, bid), fetch=False)
    return redirect("/brands")


@app.post("/brands/{bid}/delete")
def brand_delete(bid: int):
    q("DELETE FROM brands WHERE id = %s", (bid,), fetch=False)
    return redirect("/brands")


# ---------- categories ----------

@app.get("/categories")
def categories(request: Request):
    rows = q("""
        SELECT c.id, c.name, pc.name AS parent, count(p.id) AS product_count
        FROM categories c
        LEFT JOIN categories pc ON pc.id = c.parent_id
        LEFT JOIN products p ON p.category_id = c.id
        GROUP BY c.id, pc.name ORDER BY c.id
    """)
    return templates.TemplateResponse(request, "categories.html", {
        "categories": rows,
        "all_categories": q("SELECT id, name FROM categories ORDER BY name"),
    })


@app.post("/categories/create")
def category_create(name: str = Form(), parent_id: str = Form("")):
    q("INSERT INTO categories (name, parent_id) VALUES (%s,%s)", (name, parent_id or None), fetch=False)
    return redirect("/categories")


@app.post("/categories/{cid}/rename")
def category_rename(cid: int, name: str = Form()):
    q("UPDATE categories SET name = %s WHERE id = %s", (name, cid), fetch=False)
    return redirect("/categories")


@app.post("/categories/{cid}/delete")
def category_delete(cid: int):
    q("DELETE FROM categories WHERE id = %s", (cid,), fetch=False)
    return redirect("/categories")


# ---------- search (reads Elasticsearch, not Postgres) ----------

@app.get("/search")
def search(request: Request):
    q_ = request.query_params.get("q", "")
    hits, total = [], 0
    if es.indices.exists(index="products"):
        body = {"match_all": {}} if not q_ else {
            "multi_match": {
                "query": q_,
                "fields": ["name^3", "brand_name^2", "category_path", "description"],
                "fuzziness": "AUTO",
            }
        }
        resp = es.search(index="products", query=body, size=50)
        total = resp["hits"]["total"]["value"]
        hits = [h["_source"] | {"id": h["_id"], "score": h["_score"]} for h in resp["hits"]["hits"]]
    template = "search_results.html" if request.headers.get("hx-request") else "search.html"
    return templates.TemplateResponse(request, template, {"q": q_, "hits": hits, "total": total})
