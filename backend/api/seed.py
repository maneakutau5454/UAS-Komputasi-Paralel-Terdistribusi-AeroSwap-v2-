"""
seed.py - Skrip Inisialisasi Data Awal PostgreSQL (12 Modul Baterai AeroSwap)
Tema Aplikasi: AeroSwap v2 - Sistem Manajemen & Alokasi Modul Baterai Tukar-Cepat

Memenuhi syarat UAS: mengisi minimal 10 data awal pada resource utama (12 modul).

Cara penggunaan di dalam container API:
1. Isi data awal secara idempoten (tidak menimpa jika data sudah ada):
   docker compose exec api python seed.py

2. Reset total tabel resources & transactions lalu isi ulang 12 data awal:
   docker compose exec api python seed.py --reset

3. Atur stok resource ID=1 menjadi nilai tertentu (mis. 5 unit untuk uji konsistensi serentak B4):
   docker compose exec api python seed.py --set-stock 1 5
"""

import asyncio
import sys
from typing import Any

import database as db

# 12 data awal modul baterai pintar AeroSwap (pengembangan lanjutan dari UTS)
INITIAL_BATTERY_MODULES: list[dict[str, Any]] = [
    {
        "kode_seri": "BAT-LIPO-6S-22A",
        "nama": "AeroPack LiPo 6S 22000mAh Heavy-Lift",
        "kategori": "Heavy-Cargo",
        "kapasitas_wh": 488.4,
        "lokasi_stasiun": "Stasiun-Pontianak-Utara",
        "harga": 85000.0,
        "stok": 250,
    },
    {
        "kode_seri": "BAT-SLD-8S-30A",
        "nama": "AeroPack Solid-State 8S 30000mAh Long-Endurance",
        "kategori": "Medical-Express",
        "kapasitas_wh": 888.0,
        "lokasi_stasiun": "Stasiun-RSUD-Soedarso",
        "harga": 125000.0,
        "stok": 200,
    },
    {
        "kode_seri": "BAT-LIION-4S-12A",
        "nama": "SkyCell Li-Ion 4S 12000mAh Agile-Courier",
        "kategori": "Urban-Parcel",
        "kapasitas_wh": 177.6,
        "lokasi_stasiun": "Stasiun-Pontianak-Kota",
        "harga": 45000.0,
        "stok": 300,
    },
    {
        "kode_seri": "BAT-LIPO-6S-16A",
        "nama": "TerraScan LiPo 6S 16000mAh LiDAR-Survey",
        "kategori": "Mapping-Geospasial",
        "kapasitas_wh": 355.2,
        "lokasi_stasiun": "Stasiun-Kubu-Raya",
        "harga": 70000.0,
        "stok": 180,
    },
    {
        "kode_seri": "BAT-HV-12S-28A",
        "nama": "TitanVolt HV 12S 28000mAh Industrial-Cargo",
        "kategori": "Heavy-Cargo",
        "kapasitas_wh": 1243.2,
        "lokasi_stasiun": "Stasiun-Pelabuhan-Dwikora",
        "harga": 160000.0,
        "stok": 150,
    },
    {
        "kode_seri": "BAT-LIFE-6S-18A",
        "nama": "EcoFlight LiFePO4 6S 18000mAh Patrol-Thermal",
        "kategori": "Forest-Fire-Patrol",
        "kapasitas_wh": 345.6,
        "lokasi_stasiun": "Stasiun-Rasau-Jaya",
        "harga": 65000.0,
        "stok": 220,
    },
    {
        "kode_seri": "BAT-SLD-6S-25A",
        "nama": "CryoMed Solid-State 6S 25000mAh Cold-Chain",
        "kategori": "Medical-Express",
        "kapasitas_wh": 555.0,
        "lokasi_stasiun": "Stasiun-Bumi-Khatulistiwa",
        "harga": 95000.0,
        "stok": 190,
    },
    {
        "kode_seri": "BAT-LIPO-4S-10A",
        "nama": "SwiftWing LiPo 4S 10000mAh Rapid-Inspect",
        "kategori": "Grid-Inspection",
        "kapasitas_wh": 148.0,
        "lokasi_stasiun": "Stasiun-Siantan-Hilir",
        "harga": 40000.0,
        "stok": 280,
    },
    {
        "kode_seri": "BAT-HV-10S-24A",
        "nama": "AgriPulse HV 10S 24000mAh Sprayer-Pro",
        "kategori": "Smart-Agriculture",
        "kapasitas_wh": 888.0,
        "lokasi_stasiun": "Stasiun-Sungai-Kakap",
        "harga": 110000.0,
        "stok": 175,
    },
    {
        "kode_seri": "BAT-LIION-6S-20A",
        "nama": "MarineGuard Li-Ion 6S 20000mAh Coastal-Relay",
        "kategori": "Maritime-Telemetry",
        "kapasitas_wh": 444.0,
        "lokasi_stasiun": "Stasiun-Jungkat-Pesisir",
        "harga": 80000.0,
        "stok": 160,
    },
    {
        "kode_seri": "BAT-SLD-12S-35A",
        "nama": "AeroMax Solid-State 12S 35000mAh Inter-Island",
        "kategori": "Heavy-Cargo",
        "kapasitas_wh": 1554.0,
        "lokasi_stasiun": "Stasiun-Supadio-Hub",
        "harga": 195000.0,
        "stok": 120,
    },
    {
        "kode_seri": "BAT-LIPO-6S-14A",
        "nama": "OrthoMap LiPo 6S 14000mAh Photogrammetry",
        "kategori": "Mapping-Geospasial",
        "kapasitas_wh": 310.8,
        "lokasi_stasiun": "Stasiun-Kampus-UMPontianak",
        "harga": 60000.0,
        "stok": 210,
    },
]


async def seed_database(reset: bool = False) -> None:
    """Mengisi tabel resources PostgreSQL dengan 12 modul baterai AeroSwap."""
    await db.init_pool()
    try:
        await db.init_db()
        pool = db.get_pool()

        async with pool.acquire() as conn:
            async with conn.transaction():
                if reset:
                    await conn.execute(
                        "TRUNCATE TABLE transactions, resources RESTART IDENTITY CASCADE;"
                    )
                    print("[RESET] Seluruh tabel transactions dan resources telah dikosongkan.")

                for item in INITIAL_BATTERY_MODULES:
                    await conn.execute(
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

            rows = await conn.fetch(
                "SELECT id, kode_seri, nama, stok FROM resources ORDER BY id ASC;"
            )
            print("=" * 76)
            print(f"INISIALISASI DATA AWAL AEROSWAP POSTGRESQL SELESAI (TOTAL: {len(rows)} MODUL)")
            print("=" * 76)
            for r in rows:
                print(f"  [ID={r['id']:02d}] {r['kode_seri']} | {r['nama']} | Stok: {r['stok']}")
            print("=" * 76)
    finally:
        await db.close_pool()


async def set_resource_stock(resource_id: int, new_stock: int) -> None:
    """Mengatur nilai stok satu resource tertentu (berguna untuk skenario uji B4)."""
    if new_stock < 0:
        raise ValueError("Nilai stok tidak boleh negatif (constraint CHECK stok >= 0).")

    await db.init_pool()
    try:
        await db.init_db()
        pool = db.get_pool()
        async with pool.acquire() as conn:
            row = await conn.fetchrow(
                """
                UPDATE resources
                SET stok = $1, updated_at = NOW()
                WHERE id = $2
                RETURNING id, kode_seri, nama, stok
                """,
                new_stock,
                resource_id,
            )
            if row is None:
                print(f"[GALAT] Resource dengan ID={resource_id} tidak ditemukan.")
                return
            print(
                f"[OK] Stok resource ID={row['id']} ({row['kode_seri']} - {row['nama']}) "
                f"diatur menjadi {row['stok']} unit."
            )
    finally:
        await db.close_pool()


if __name__ == "__main__":
    if "--reset" in sys.argv:
        asyncio.run(seed_database(reset=True))
    elif "--set-stock" in sys.argv:
        idx = sys.argv.index("--set-stock")
        if len(sys.argv) < idx + 3:
            print("Penggunaan: python seed.py --set-stock <resource_id> <stok_baru>")
            sys.exit(1)
        res_id = int(sys.argv[idx + 1])
        stok_val = int(sys.argv[idx + 2])
        asyncio.run(set_resource_stock(res_id, stok_val))
    else:
        asyncio.run(seed_database(reset=False))
