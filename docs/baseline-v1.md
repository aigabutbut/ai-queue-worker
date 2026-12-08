# Baseline v1.0.0 — uji ketahanan homelab

Rekaman perilaku dan kinerja worker **v1.0.0** sebelum pekerjaan V2 dimulai. Dokumen ini adalah
**gerbang regresi**: setiap rilis V2+ harus lulus skenario yang sama dengan angka yang sebanding
(lihat [Aturan gerbang](#aturan-gerbang-regresi)).

- Tanggal: 2026-12-07
- Skrip: `scripts/resilience_homelab.py` (semua tes: `dup conc graceful kill outage tokens persist`),
  `OUTAGE_SECONDS=90`, dijalankan 3× berturut-turut dengan jeda 30 detik.
- Hasil: **3/3 putaran lulus 21/21 cek (63/63)**.

## Lingkungan

| Komponen | Nilai |
|---|---|
| Image worker | `ghcr.io/aigabutbut/ai-queue-worker:sha-4a6969d` (tag git `v1.0.0`) |
| Instance worker | 1 (`ai-general-worker-1`), subject `jobs.ai.process`, durable `ai-queue-worker` |
| NATS | 2.12.7, JetStream + KV, satu node |
| Backend LLM | llama.cpp `gpt-oss-20b` UD-Q4_K_XL, 1× RTX 3060 Ti 8 GB, `-ngl 99 -ncmoe 14 -c 16384`, **4 slot** server |
| VM backend | 4 vCPU, RAM 16 GB **tanpa ballooning** (lihat catatan) |
| Kecepatan generate | ±17 tok/dtk (diukur langsung sebelum uji, `max_tokens=400`) |

### Setting worker

| Env | Nilai |
|---|---|
| `WORKER_CONCURRENCY` | 2 (= `max_ack_pending` consumer) |
| `LLM_MAX_CONCURRENCY` | 1 |
| `JOB_TIMEOUT` | 300 s |
| `LLM_READ_TIMEOUT` | 290 s |
| `JOB_TIMEOUT_MAX_RETRIES` | 1 |
| `OUTPUT_MODE` | `both` |
| Lainnya (default) | `SHUTDOWN_TIMEOUT` 60 s, `ack_wait` 60 s, antre slot inference maks 120 s |

## Hasil per skenario

Durasi = selisih waktu header skenario pada log skrip (detik).

| Skenario | Cek | Putaran 1 | Putaran 2 | Putaran 3 |
|---|---|---|---|---|
| T4 duplikasi, payload invalid, error permanen → DLQ | 5 | 10.6 | 10.6 | 9.1 |
| T3 6 job bersamaan | 3 | 190.6 | 227.6 | 217.9 |
| T1a SIGTERM saat job pendek (< 60 s) | 1 | 29.7 | 14.8 | 14.7 |
| T1a' SIGTERM saat job panjang (> 60 s) | 1 | 213.6 | 210.7 | 213.5 |
| T1b SIGKILL saat job berjalan | 2 | 145.1 | 140.6 | 142.2 |
| T2 llama.cpp mati ±96–108 s lalu hidup | 2 | 126.1 | 107.2 | 107.5 |
| T6 `max_tokens` sangat kecil (8, 24) | 3 | 5.0 | 4.5 | 4.1 |
| T5 restart NATS + worker, hasil tetap ada | 4 | 14.8 | 14.7 | 14.7 |
| **Total** | **21** | **735.5** | **730.7** | **723.7** |

### Angka kunci

| Metrik | P1 | P2 | P3 |
|---|---|---|---|
| T3: 6 job selesai dalam | 189 s | 226 s | 216 s |
| T3: inference aktif maks | 1 | 1 | 1 |
| T3: pesan in-flight maks | 2 | 2 | 2 |
| T1a: restart worker | 23 s | 8 s | 8 s |
| T1a': restart (menunggu `SHUTDOWN_TIMEOUT`) | 63 s | 64 s | 64 s |
| T2: llama siap lagi setelah start | 16 s | 3 s | 3 s |

### Latensi job (dari log worker, `duration_ms` pada "job selesai", 36 job)

| Kelompok | n | p50 | p95 | min | maks |
|---|---|---|---|---|---|
| T3 (6 job bersamaan × 3) | 18 | 61.4 s | 86.4 s | 23.1 s | 92.1 s |
| Job tunggal skenario lain | 18 | 9.9 s | 142.2 s | 2.8 s | 142.3 s |
| Semua | 36 | 57.7 s | 140.0 s | 2.8 s | 142.3 s |

Job tunggal per jenis (rata-rata 3 putaran): `graceful-long` (max_tokens 1500) ±141 s,
`crash` (setelah redelivery) ±82 s, `graceful-short` (max_tokens 400) 11–26 s.

Histogram Prometheus (`ai_worker_llm_latency_seconds`, `ai_worker_queue_wait_seconds`) **tidak**
dipakai: counter ter-reset karena T5 me-restart worker di akhir setiap putaran. Untuk V2, ambil
snapshot metrics sebelum T5 atau hitung dari log seperti di atas.

## Catatan: percobaan pertama (tidak dipakai sebagai baseline)

Percobaan pertama di hari yang sama: putaran 1–2 lulus 21/21, putaran 3 **18/21** (T1a, T1a', T2
"job baru setelah pemulihan"). Penyebabnya bukan worker. VM backend memakai ballooning
(`balloon` min 6 GB) sehingga RAM guest menyusut ke ±5,2 GB. Bobot expert yang di-offload ke CPU
(`-ncmoe 14`) jadi terus dibaca ulang dari swap/disk, dan llama.cpp hanya menghasilkan 5–9 tok/dtk.
Job "pendek" lalu melewati `SHUTDOWN_TIMEOUT`, dan job panjang yang kena `JOB_TIMEOUT` memegang
satu-satunya slot inference.

Ballooning tidak berguna pada VM dengan GPU passthrough karena memorinya terkunci di host. Setelah
`balloon` disamakan dengan `memory` (16 GB), kecepatan kembali ±17 tok/dtk dan semua putaran lulus.

**Pelajaran untuk gerbang:** skenario T1a/T1a'/T2 sensitif terhadap kecepatan backend. Sebelum
menjalankan gerbang, ukur tok/dtk backend dulu. Kalau jauh di bawah ±15 tok/dtk, perbaiki
lingkungannya sebelum menyalahkan kode.

## Aturan gerbang regresi

Berlaku untuk setiap rilis V2+ yang dijalankan di lingkungan yang sama:

1. **Ke-21 cek wajib lulus** di 3 putaran berturut-turut. Tidak ada cek yang boleh dihapus atau
   dilonggarkan. Skenario baru boleh ditambahkan.
2. **Waktu**: total per putaran dan "T3 6 job selesai dalam" tidak boleh lebih dari **+20%** dari
   rata-rata baseline (total ±730 s → maks 876 s; T3 ±210 s → maks 252 s), dengan kecepatan backend
   yang sebanding.
3. **Batas concurrency**: T3 inference aktif maks = `LLM_MAX_CONCURRENCY` dan in-flight maks =
   `WORKER_CONCURRENCY` harus tetap terpenuhi pada setting yang sama.
4. Kalau ada yang melewati batas, catat kecepatan backend saat itu. Ulang setelah lingkungan sehat
   sebelum menyimpulkan ada regresi.
