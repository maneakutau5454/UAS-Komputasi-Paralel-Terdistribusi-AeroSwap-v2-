"""
database.py - Modul Manajemen Basis Data PostgreSQL Asinkron (asyncpg + Connection Pool)
Tema Aplikasi: AeroSwap v2 - Sistem Manajemen & Alokasi Modul Baterai Tukar-Cepat
               Armada Drone Logistik (Arsitektur Terdistribusi UAS KPnT)

Seluruh operasi basis data bersifat non-blocking menggunakan asyncpg dengan
connection pool agar event loop FastAPI tetap responsif pada beban konkuren tinggi.
"""

from __future__ import annotations

import logging
import os
from datetime import datetime
from typing import Any, Optional

import asyncpg
from dotenv import load_dotenv

load_dotenv()

logger = logging.getLogger("aeroswap.database")

# Konfigurasi koneksi PostgreSQL dibaca sepenuhnya dari variabel lingkungan (.env / Docker Compose)
DATABASE_URL: str = os.getenv("DATABASE_URL", "")

# Jumlah koneksi minimum dan maksimum pada asyncpg connection pool per worker Uvicorn.
# Dengan default min=2 dan max=10:
# - 1 worker Uvicorn membuka 2..10 koneksi ke PostgreSQL.
# - 4 worker Uvicorn membuka total maksimal 40 koneksi (aman di bawah max_connections=100).
DB_POOL_MIN_SIZE: int = int(os.getenv("DB_POOL_MIN_SIZE", "2"))
DB_POOL_MAX_SIZE: int = int(os.getenv("DB_POOL_MAX_SIZE", "10"))

# ID kunci advisory lock PostgreSQL untuk mencegah race condition inisialisasi skema
# ketika beberapa proses worker Uvicorn melakukan startup secara bersamaan.
INIT_ADVISORY_LOCK_ID: int = 7391024

_pool: Optional[asyncpg.Pool] = None


class DuplicateKodeSeriError(Exception):
    """Pengecualian ketika kode_seri modul baterai sudah terdaftar di PostgreSQL."""


# Skema tabel resource utama (modul baterai pintar di stasiun AeroSwap).
# Memenuhi syarat B4: memiliki kolom kuantitas integer ('stok') dengan constraint CHECK (stok >= 0).
CREATE_RESOURCE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS resources (
    id SERIAL PRIMARY KEY,
    kode_seri VARCHAR(50) NOT NULL UNIQUE,
    nama VARCHAR(120) NOT NULL,
    kategori VARCHAR(60) NOT NULL,
    kapasitas_wh DOUBLE PRECISION NOT NULL CHECK (kapasitas_wh > 0),
    lokasi_stasiun VARCHAR(100) NOT NULL,
    harga DOUBLE PRECISION NOT NULL CHECK (harga > 0),
    stok INTEGER NOT NULL CHECK (stok >= 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
"""

# Skema tabel transaksi penukaran baterai drone.
# Memenuhi syarat B2 & B4: menyimpan status siklus hidup transaksi dan indeks kolom filter.
CREATE_TRANSACTION_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS transactions (
    id SERIAL PRIMARY KEY,
    item_id INTEGER NOT NULL REFERENCES resources(id) ON DELETE CASCADE,
    qty INTEGER NOT NULL CHECK (qty > 0),
    kode_drone VARCHAR(60) NOT NULL DEFAULT 'DRN-LOGISTIK-01',
    total_biaya DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    status VARCHAR(20) NOT NULL CHECK (status IN ('pending', 'processing', 'completed', 'failed')),
    keterangan TEXT NOT NULL DEFAULT 'Menunggu antrean worker RabbitMQ',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
"""

CREATE_INDEXES_SQL = [
    "CREATE INDEX IF NOT EXISTS idx_resources_kategori ON resources (kategori);",
    "CREATE INDEX IF NOT EXISTS idx_resources_lokasi ON resources (lokasi_stasiun);",
    "CREATE INDEX IF NOT EXISTS idx_transactions_status ON transactions (status);",
    "CREATE INDEX IF NOT EXISTS idx_transactions_item_id ON transactions (item_id);",
    "CREATE INDEX IF NOT EXISTS idx_transactions_created_at ON transactions (created_at DESC);",
]


def _serialize_record(record: asyncpg.Record) -> dict[str, Any]:
    """Mengubah baris asyncpg.Record menjadi dict Python dengan format ISO-8601 untuk datetime."""
    data = dict(record)
    for key, value in data.items():
        if isinstance(value, datetime):
            data[key] = value.isoformat()
    return data


async def init_pool() -> asyncpg.Pool:
    """
    Menginisialisasi connection pool asyncpg secara asinkron.
    Connection pool memungkinkan banyak coroutine berbagi koneksi TCP PostgreSQL
    tanpa overhead handshake berulang di setiap request HTTP.
    """
    global _pool
    if _pool is None:
        logger.info(
            "Membuka connection pool asyncpg (min_size=%d, max_size=%d)...",
            DB_POOL_MIN_SIZE,
            DB_POOL_MAX_SIZE,
        )
        _pool = await asyncpg.create_pool(
            dsn=DATABASE_URL,
            min_size=DB_POOL_MIN_SIZE,
            max_size=DB_POOL_MAX_SIZE,
            command_timeout=15.0,
        )
    return _pool


async def close_pool() -> None:
    """Menutup connection pool asyncpg secara rapi saat aplikasi berhenti."""
    global _pool
    if _pool is not None:
        await _pool.close()
        _pool = None
        logger.info("Connection pool asyncpg telah ditutup.")


def get_pool() -> asyncpg.Pool:
    """Mengembalikan instance pool aktif atau memicu galat jika belum diinisialisasi."""
    if _pool is None:
        raise RuntimeError("Connection pool PostgreSQL belum diinisialisasi.")
    return _pool


async def check_db_health() -> bool:
    """Memeriksa kesehatan koneksi PostgreSQL dengan query ringan SELECT 1."""
    try:
        pool = get_pool()
        async with pool.acquire() as conn:
            result = await conn.fetchval("SELECT 1;")
            return result == 1
    except Exception as exc:
        logger.error("Healthcheck PostgreSQL gagal: %s", exc)
        return False


async def init_db() -> None:
    """
    Membuat tabel resources, transactions, dan indeks secara idempoten.
    Menggunakan pg_advisory_xact_lock agar aman saat dijalankan serentak oleh
    multi-worker Uvicorn (--workers 4) tanpa bentrokan DDL.
    """
    pool = get_pool()
    async with pool.acquire() as conn:
        async with conn.transaction():
            await conn.execute("SELECT pg_advisory_xact_lock($1);", INIT_ADVISORY_LOCK_ID)
            await conn.execute(CREATE_RESOURCE_TABLE_SQL)
            await conn.execute(CREATE_TRANSACTION_TABLE_SQL)
            for idx_sql in CREATE_INDEXES_SQL:
                await conn.execute(idx_sql)
    logger.info("Skema tabel dan indeks PostgreSQL berhasil diverifikasi.")


async def seed_if_empty(items: list[dict[str, Any]]) -> int:
    """
    Mengisi data awal secara aman (idempoten) hanya apabila tabel resources masih kosong.
    Dilindungi advisory lock transaksi agar aman pada startup 4 worker Uvicorn.
    """
    pool = get_pool()
    async with pool.acquire() as conn:
        async with conn.transaction():
            await conn.execute("SELECT pg_advisory_xact_lock($1);", INIT_ADVISORY_LOCK_ID)
            existing_count = await conn.fetchval("SELECT COUNT(*) FROM resources;")
            if existing_count and existing_count > 0:
                return 0

            inserted = 0
            for item in items:
                status_tag = await conn.execute(
                    """
                    INSERT INTO resources (
                        kode_seri, nama, kategori, kapasitas_wh, lokasi_stasiun, harga, stok
                    ) VALUES ($1, $2, $3, $4, $5, $6, $7)
                    ON CONFLICT (kode_seri) DO NOTHING
                    """,
                    item["kode_seri"],
                    item["nama"],
                    item["kategori"],
                    item["kapasitas_wh"],
                    item["lokasi_stasiun"],
                    item["harga"],
                    item["stok"],
                )
                if status_tag.endswith("1"):
                    inserted += 1
            return inserted


# =====================================================================
# OPERASI CRUD RESOURCE UTAMA (B1 & B4) - ASINKRON VIA ASYNCPG POOL
# =====================================================================

async def get_all_resources(skip: int = 0, limit: int = 10) -> tuple[list[dict[str, Any]], int]:
    """
    Mengambil daftar modul baterai dengan paginasi (OFFSET/LIMIT) sekaligus
    total seluruh baris agar frontend Laravel dapat menghitung jumlah halaman.
    """
    pool = get_pool()
    async with pool.acquire() as conn:
        total = await conn.fetchval("SELECT COUNT(*) FROM resources;")
        rows = await conn.fetch(
            """
            SELECT id, kode_seri, nama, kategori, kapasitas_wh, lokasi_stasiun,
                   harga, stok, created_at, updated_at
            FROM resources
            ORDER BY id ASC
            LIMIT $1 OFFSET $2
            """,
            limit,
            skip,
        )
        return [_serialize_record(r) for r in rows], int(total or 0)


async def get_resource_by_id(resource_id: int) -> Optional[dict[str, Any]]:
    """Mengambil detail satu modul baterai berdasarkan ID secara asinkron."""
    pool = get_pool()
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            """
            SELECT id, kode_seri, nama, kategori, kapasitas_wh, lokasi_stasiun,
                   harga, stok, created_at, updated_at
            FROM resources
            WHERE id = $1
            """,
            resource_id,
        )
        return _serialize_record(row) if row else None


async def create_resource(data: dict[str, Any]) -> dict[str, Any]:
    """Menambahkan modul baterai baru ke PostgreSQL dan mengembalikan baris hasil insert."""
    pool = get_pool()
    async with pool.acquire() as conn:
        try:
            row = await conn.fetchrow(
                """
                INSERT INTO resources (
                    kode_seri, nama, kategori, kapasitas_wh, lokasi_stasiun, harga, stok
                ) VALUES ($1, $2, $3, $4, $5, $6, $7)
                RETURNING id, kode_seri, nama, kategori, kapasitas_wh, lokasi_stasiun,
                          harga, stok, created_at, updated_at
                """,
                data["kode_seri"],
                data["nama"],
                data["kategori"],
                data["kapasitas_wh"],
                data["lokasi_stasiun"],
                data["harga"],
                data["stok"],
            )
            return _serialize_record(row)
        except asyncpg.UniqueViolationError as exc:
            raise DuplicateKodeSeriError(
                f"Kode seri '{data['kode_seri']}' sudah terdaftar di basis data."
            ) from exc


async def update_resource(resource_id: int, data: dict[str, Any]) -> Optional[dict[str, Any]]:
    """Memperbarui seluruh atribut modul baterai berdasarkan ID secara asinkron."""
    pool = get_pool()
    async with pool.acquire() as conn:
        try:
            row = await conn.fetchrow(
                """
                UPDATE resources
                SET kode_seri = $1,
                    nama = $2,
                    kategori = $3,
                    kapasitas_wh = $4,
                    lokasi_stasiun = $5,
                    harga = $6,
                    stok = $7,
                    updated_at = NOW()
                WHERE id = $8
                RETURNING id, kode_seri, nama, kategori, kapasitas_wh, lokasi_stasiun,
                          harga, stok, created_at, updated_at
                """,
                data["kode_seri"],
                data["nama"],
                data["kategori"],
                data["kapasitas_wh"],
                data["lokasi_stasiun"],
                data["harga"],
                data["stok"],
                resource_id,
            )
            return _serialize_record(row) if row else None
        except asyncpg.UniqueViolationError as exc:
            raise DuplicateKodeSeriError(
                f"Kode seri '{data['kode_seri']}' sudah digunakan oleh modul baterai lain."
            ) from exc


async def delete_resource(resource_id: int) -> bool:
    """Menghapus permanen (hard delete) satu modul baterai berdasarkan ID."""
    pool = get_pool()
    async with pool.acquire() as conn:
        result = await conn.execute(
            "DELETE FROM resources WHERE id = $1;",
            resource_id,
        )
        # Format string status asyncpg: "DELETE <jumlah_baris>"
        return result.endswith("1")


# =====================================================================
# OPERASI TRANSAKSI & LAPORAN RINGKASAN (B1, B2, B4)
# =====================================================================

async def create_pending_transaction(
    item_id: int,
    qty: int,
    kode_drone: str,
) -> tuple[str, Optional[dict[str, Any]]]:
    """
    Memvalidasi keberadaan resource dan kecukupan stok saat permintaan diterima,
    lalu mencatat transaksi baru berstatus awal 'pending'.

    PENTING (Ketentuan B2 UAS):
    Layanan API TIDAK mengurangi stok resource di sini. Pengurangan stok dilakukan
    sepenuhnya oleh Worker transaksi secara atomik menggunakan SELECT ... FOR UPDATE
    ketika pesan dari RabbitMQ diproses hingga berhasil.
    """
    pool = get_pool()
    async with pool.acquire() as conn:
        async with conn.transaction():
            resource_row = await conn.fetchrow(
                "SELECT id, nama, kode_seri, harga, stok FROM resources WHERE id = $1;",
                item_id,
            )
            if resource_row is None:
                return "not_found", None

            stok_tersedia = int(resource_row["stok"])
            if stok_tersedia < qty:
                return "insufficient", {"stok_tersedia": stok_tersedia}

            total_biaya = float(resource_row["harga"]) * qty
            trx_row = await conn.fetchrow(
                """
                INSERT INTO transactions (
                    item_id, qty, kode_drone, total_biaya, status, keterangan
                ) VALUES ($1, $2, $3, $4, 'pending', 'Antrean dikirim ke RabbitMQ')
                RETURNING id, item_id, qty, kode_drone, total_biaya, status,
                          keterangan, created_at, updated_at
                """,
                item_id,
                qty,
                kode_drone,
                total_biaya,
            )
            trx_dict = _serialize_record(trx_row)
            trx_dict["nama_resource"] = resource_row["nama"]
            trx_dict["kode_seri"] = resource_row["kode_seri"]
            trx_dict["stok_saat_diterima"] = stok_tersedia
            return "ok", trx_dict


async def delete_transaction(trx_id: int) -> bool:
    """
    Menghapus catatan transaksi 'pending' apabila publikasi ke RabbitMQ gagal
    setelah 3x retry (Skenario C2.2) agar tidak meninggalkan status menyesatkan di DB.
    """
    pool = get_pool()
    async with pool.acquire() as conn:
        result = await conn.execute(
            "DELETE FROM transactions WHERE id = $1;",
            trx_id,
        )
        return result.endswith("1")


async def get_all_transactions(
    status_filter: Optional[str] = None,
    skip: int = 0,
    limit: int = 50,
) -> list[dict[str, Any]]:
    """
    Mengambil daftar transaksi beserta informasi modul baterai terkait.
    Mendukung filter ?status=pending|processing|completed|failed (memanfaatkan indeks status).
    """
    pool = get_pool()
    async with pool.acquire() as conn:
        if status_filter:
            rows = await conn.fetch(
                """
                SELECT t.id, t.item_id, t.qty, t.kode_drone, t.total_biaya,
                       t.status, t.keterangan, t.created_at, t.updated_at,
                       r.nama AS nama_resource, r.kode_seri, r.stok AS sisa_stok_resource
                FROM transactions t
                LEFT JOIN resources r ON t.item_id = r.id
                WHERE t.status = $1
                ORDER BY t.id DESC
                LIMIT $2 OFFSET $3
                """,
                status_filter,
                limit,
                skip,
            )
        else:
            rows = await conn.fetch(
                """
                SELECT t.id, t.item_id, t.qty, t.kode_drone, t.total_biaya,
                       t.status, t.keterangan, t.created_at, t.updated_at,
                       r.nama AS nama_resource, r.kode_seri, r.stok AS sisa_stok_resource
                FROM transactions t
                LEFT JOIN resources r ON t.item_id = r.id
                ORDER BY t.id DESC
                LIMIT $1 OFFSET $2
                """,
                limit,
                skip,
            )
        return [_serialize_record(r) for r in rows]


async def get_transaction_by_id(trx_id: int) -> Optional[dict[str, Any]]:
    """Mengambil detail satu transaksi beserta status terkini berdasarkan ID."""
    pool = get_pool()
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            """
            SELECT t.id, t.item_id, t.qty, t.kode_drone, t.total_biaya,
                   t.status, t.keterangan, t.created_at, t.updated_at,
                   r.nama AS nama_resource, r.kode_seri, r.stok AS sisa_stok_resource
            FROM transactions t
            LEFT JOIN resources r ON t.item_id = r.id
            WHERE t.id = $1
            """,
            trx_id,
        )
        return _serialize_record(row) if row else None


async def get_summary_report() -> dict[str, Any]:
    """
    Menghasilkan laporan agregat operasional untuk endpoint GET /reports/ringkasan:
    - Total resource & akumulasi stok baterai siap pakai
    - Jumlah transaksi per status (pending, processing, completed, failed)
    - Total unit baterai berhasil dialokasikan & total pendapatan transaksi completed
    - 5 modul baterai paling aktif ditransaksikan
    """
    pool = get_pool()
    async with pool.acquire() as conn:
        res_agg = await conn.fetchrow(
            """
            SELECT COUNT(*) AS total_resource,
                   COALESCE(SUM(stok), 0) AS total_stok_tersedia,
                   COUNT(*) FILTER (WHERE stok = 0) AS jumlah_stok_habis
            FROM resources;
            """
        )

        status_rows = await conn.fetch(
            """
            SELECT status,
                   COUNT(*) AS jumlah,
                   COALESCE(SUM(qty), 0) AS total_unit,
                   COALESCE(SUM(total_biaya), 0.0) AS total_biaya
            FROM transactions
            GROUP BY status;
            """
        )

        per_status = {
            "pending": 0,
            "processing": 0,
            "completed": 0,
            "failed": 0,
        }
        total_transaksi = 0
        total_unit_berhasil = 0
        total_pendapatan_berhasil = 0.0

        for row in status_rows:
            st = row["status"]
            jml = int(row["jumlah"])
            if st in per_status:
                per_status[st] = jml
            total_transaksi += jml
            if st == "completed":
                total_unit_berhasil = int(row["total_unit"])
                total_pendapatan_berhasil = float(row["total_biaya"])

        top_rows = await conn.fetch(
            """
            SELECT r.id, r.kode_seri, r.nama, r.lokasi_stasiun, r.stok,
                   COUNT(t.id) AS total_transaksi,
                   COALESCE(SUM(CASE WHEN t.status = 'completed' THEN t.qty ELSE 0 END), 0) AS unit_dialokasikan
            FROM resources r
            LEFT JOIN transactions t ON t.item_id = r.id
            GROUP BY r.id, r.kode_seri, r.nama, r.lokasi_stasiun, r.stok
            ORDER BY total_transaksi DESC, r.id ASC
            LIMIT 5;
            """
        )

        return {
            "total_resource": int(res_agg["total_resource"] or 0),
            "total_stok_tersedia": int(res_agg["total_stok_tersedia"] or 0),
            "jumlah_stok_habis": int(res_agg["jumlah_stok_habis"] or 0),
            "total_transaksi": total_transaksi,
            "transaksi_per_status": per_status,
            "total_unit_berhasil_dialokasikan": total_unit_berhasil,
            "total_pendapatan_completed": total_pendapatan_berhasil,
            "top_resources": [
                {
                    "id": int(r["id"]),
                    "kode_seri": r["kode_seri"],
                    "nama": r["nama"],
                    "lokasi_stasiun": r["lokasi_stasiun"],
                    "stok": int(r["stok"]),
                    "total_transaksi": int(r["total_transaksi"]),
                    "unit_dialokasikan": int(r["unit_dialokasikan"]),
                }
                for r in top_rows
            ],
        }
