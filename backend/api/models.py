"""
models.py - Skema Validasi Request & Serialisasi Response menggunakan Pydantic v2
Tema Aplikasi: AeroSwap v2 - Sistem Manajemen & Alokasi Modul Baterai Tukar-Cepat
               Armada Drone Logistik (UAS Komputasi Paralel dan Terdistribusi)
"""

from typing import Optional
from pydantic import BaseModel, ConfigDict, Field


# =====================================================================
# SKEMA RESOURCE UTAMA (MODUL BATERAI DRONE) - B1
# =====================================================================

class ResourceBase(BaseModel):
    """Skema dasar atribut modul baterai pintar pada stasiun tukar-cepat AeroSwap."""

    kode_seri: str = Field(
        ...,
        min_length=3,
        max_length=50,
        description="Kode seri unik modul baterai (contoh: BAT-LIPO-6S-22A)",
    )
    nama: str = Field(
        ...,
        min_length=3,
        max_length=120,
        description="Nama lengkap modul baterai drone",
    )
    kategori: str = Field(
        ...,
        min_length=2,
        max_length=60,
        description="Kategori misi drone (Heavy-Cargo, Medical-Express, Mapping-Geospasial, dll.)",
    )
    kapasitas_wh: float = Field(
        ...,
        gt=0,
        description="Kapasitas energi modul baterai dalam Watt-hour (Wh)",
    )
    lokasi_stasiun: str = Field(
        ...,
        min_length=3,
        max_length=100,
        description="Lokasi stasiun pengisian/penukaran baterai (Docking Station)",
    )
    harga: float = Field(
        ...,
        gt=0,
        description="Biaya sewa/penukaran per siklus terbang (Rp)",
    )
    stok: int = Field(
        ...,
        ge=0,
        description="Kuantitas unit baterai Full-Charged siap pakai (constraint >= 0)",
    )


class ResourceCreate(ResourceBase):
    """Skema request body untuk menambah modul baterai baru (POST /resource)."""

    model_config = ConfigDict(
        json_schema_extra={
            "example": {
                "kode_seri": "BAT-HV-8S-30A",
                "nama": "AeroPack Solid-State 8S 30000mAh Ultra-Cargo",
                "kategori": "Heavy-Cargo",
                "kapasitas_wh": 888.0,
                "lokasi_stasiun": "Hub-Supadio-Aerospace",
                "harga": 120000.0,
                "stok": 15,
            }
        }
    )


class ResourceUpdate(ResourceBase):
    """Skema request body untuk memperbarui modul baterai (PUT /resource/{id})."""

    model_config = ConfigDict(
        json_schema_extra={
            "example": {
                "kode_seri": "BAT-HV-8S-30A",
                "nama": "AeroPack Solid-State 8S 30000mAh Ultra-Cargo (Rev.2)",
                "kategori": "Heavy-Cargo",
                "kapasitas_wh": 888.0,
                "lokasi_stasiun": "Hub-Supadio-Aerospace",
                "harga": 115000.0,
                "stok": 25,
            }
        }
    )


class ResourceResponse(BaseModel):
    """Skema response serialisasi data modul baterai."""

    id: int
    kode_seri: str
    nama: str
    kategori: str
    kapasitas_wh: float
    lokasi_stasiun: str
    harga: float
    stok: int
    created_at: Optional[str] = None
    updated_at: Optional[str] = None

    model_config = ConfigDict(from_attributes=True)


class DeleteResourceResponse(BaseModel):
    """Skema response saat resource berhasil dihapus permanen (hard delete)."""

    message: str
    deleted_id: int


# =====================================================================
# SKEMA TRANSAKSI ASINKRON VIA RABBITMQ - B1 & B2
# =====================================================================

class TransactionCreate(BaseModel):
    """
    Skema request body untuk membuat transaksi penukaran baterai (POST /transactions).
    Validasi Pydantic menjamin item_id > 0 dan qty > 0 (422 Unprocessable Entity bila gagal).
    """

    item_id: int = Field(
        ...,
        gt=0,
        description="ID modul baterai yang akan ditukar/dialokasikan",
    )
    qty: int = Field(
        ...,
        gt=0,
        description="Jumlah unit baterai yang diminta (wajib lebih dari 0)",
    )
    kode_drone: str = Field(
        default="DRN-MED-PONTIANAK-01",
        min_length=2,
        max_length=60,
        description="Kode registrasi unit drone peminta penukaran baterai",
    )
    simulate_worker_error: bool = Field(
        default=False,
        description=(
            "Opsional (khusus pengujian DLQ): jika true, worker menyimulasikan kegagalan "
            "teknis berulang hingga pesan dipindahkan ke transaksi.dlq."
        ),
    )

    model_config = ConfigDict(
        json_schema_extra={
            "example": {
                "item_id": 1,
                "qty": 1,
                "kode_drone": "DRN-MED-PONTIANAK-01",
                "simulate_worker_error": False,
            }
        }
    )


class TransactionAcceptedResponse(BaseModel):
    """
    Skema response instan 202 Accepted saat transaksi dicatat dengan status 'pending'
    dan pesan berhasil dipublikasikan ke antrean RabbitMQ 'transaksi'.
    """

    id: int
    item_id: int
    qty: int
    kode_drone: str
    total_biaya: float
    status: str
    nama_resource: Optional[str] = None
    kode_seri: Optional[str] = None
    keterangan: str
    message: str


class TransactionDetailResponse(BaseModel):
    """Skema response detail transaksi beserta status terkininya."""

    id: int
    item_id: int
    qty: int
    kode_drone: str
    total_biaya: float
    status: str
    keterangan: Optional[str] = None
    created_at: str
    updated_at: str
    nama_resource: Optional[str] = None
    kode_seri: Optional[str] = None
    sisa_stok_resource: Optional[int] = None

    model_config = ConfigDict(from_attributes=True)


# =====================================================================
# SKEMA LAPORAN RINGKASAN (GET /reports/ringkasan) - B1
# =====================================================================

class StatusCountBreakdown(BaseModel):
    """Rincian jumlah transaksi per status siklus hidup."""

    pending: int = 0
    processing: int = 0
    completed: int = 0
    failed: int = 0


class TopResourceItem(BaseModel):
    """Ringkasan modul baterai yang paling sering ditransaksikan."""

    id: int
    kode_seri: str
    nama: str
    lokasi_stasiun: str
    stok: int
    total_transaksi: int
    unit_dialokasikan: int


class SummaryReportResponse(BaseModel):
    """Skema response agregat untuk endpoint GET /reports/ringkasan."""

    total_resource: int
    total_stok_tersedia: int
    jumlah_stok_habis: int
    total_transaksi: int
    transaksi_per_status: StatusCountBreakdown
    total_unit_berhasil_dialokasikan: int
    total_pendapatan_completed: float
    top_resources: list[TopResourceItem]


# =====================================================================
# SKEMA SESSION OPERATOR DI REDIS DENGAN TTL (OPSIONAL B3.3)
# =====================================================================

class OperatorSessionLogin(BaseModel):
    """Payload pembuatan session operator stasiun yang disimpan di Redis dengan TTL."""

    nama_operator: str = Field(
        ...,
        min_length=2,
        max_length=80,
        description="Nama operator stasiun AeroSwap",
    )
    stasiun: str = Field(
        default="Stasiun-Pontianak-Utara",
        min_length=3,
        max_length=100,
        description="Lokasi stasiun yang sedang dipantau",
    )


class OperatorSessionResponse(BaseModel):
    """Informasi session operator aktif beserta sisa TTL di Redis."""

    token: str
    nama_operator: str
    stasiun: str
    login_at: str
    ttl_seconds: int
