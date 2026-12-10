# n8n-nodes-ai-queue

Community node n8n untuk [ai-queue-worker](../../README.md): jalankan prompt di model llama.cpp lokal lewat
antrean NATS JetStream. Antrean menangani retry, DLQ, batas GPU, dan job yang selamat walau ada restart.
Node ini memakai HTTP gateway worker (`/v1/jobs`); n8n tidak perlu library NATS.

```
n8n ── AI Queue node ──► gateway :8088 ──► NATS jobs.ai.process ──► worker ──► llama.cpp
```

## Operasi

| Operasi | Fungsi |
|---|---|
| **Run** | Kirim job dan tunggu jawabannya (default 300 detik). Inilah yang biasanya dipakai. |
| **Submit** | Kirim job tanpa menunggu. Keluarannya `job_id` dengan status `queued`. |
| **Embedding** | Ubah daftar teks menjadi vektor embedding dan tunggu hasilnya (0.2.0, butuh gateway V3). |
| **Get** | Ambil status atau jawaban sebuah `job_id`, opsional sambil menunggu sampai selesai. |

Input berupa **Prompt** tunggal atau **Messages** (riwayat chat system/user/assistant). Opsi yang tersedia:
`Max Tokens` (default 1024), `Temperature`, `Top P`, `Top K`, `Seed`, `Stop Sequences`, `Presence/Frequency Penalty`,
`System Prompt`, `Model`, `Metadata (JSON)`, `Custom Job ID`, `Fail on Job Failure`.

### Job Kind (0.2.0)
Field **Job Kind** memilih rute di gateway V3 (`coding`, `analysis`, …). Daftarnya dimuat dari `GET /v1/routes`
dan dipilah per jenis: Run/Submit hanya menampilkan rute chat, Embedding hanya rute embedding. Untuk mengetik
kind secara bebas, ubah field ke *Expression*.

**Default Route** (nilai kosong) mengirim job tanpa `kind`, sehingga payload sama persis dengan node 0.1.x dan
tetap jalan di gateway V2. Gateway yang belum punya `/v1/routes` atau tidak memakai routing hanya menampilkan
Default Route. Kind yang tidak dikenal ditolak gateway dengan HTTP 400. Node tidak mengisi `schema_version`,
karena gateway V3 mengisinya sendiri.

### Data Class (0.3.0)
Field **Data Class** (bawaan **Sensitive**) menandai isi job. Rute cloud (`provider: cloud` di `GET /v1/routes`,
ditandai *CLOUD* di daftar Job Kind) hanya menerima job **Normal**; job Sensitive ke rute cloud ditolak gateway
dengan HTTP 403. Sensitive tidak mengubah payload sama sekali, jadi tetap kompatibel dengan gateway lama. Pilih
Normal hanya untuk data yang bukan data pribadi (bukan e-mail, data pengguna, atau rahasia). Credential dengan key
klien yang diizinkan memakai kind cloud diatur di gateway (`GATEWAY_CLIENTS_JSON`).

### Escalate on Fail (0.3.1)
Muncul bila Data Class = **Normal** (operasi chat saja). Hidup = job dikirim dengan `routing.escalate_on_fail`, jadi
model lokal boleh menyerahkan job ke rute cloud cadangannya bila gagal (rute dengan `escalate` di gateway; lihat
`GET /v1/routes`). Mati (bawaan) = payload tidak berubah. Butuh gateway/worker ai-queue-worker yang mengenal schema 3
eskalasi; gateway lama menolak field `routing` dengan HTTP 400.

### Embedding (0.2.0)
Isi **Texts** dengan satu teks per baris, atau array JSON berisi string lewat expression, misalnya
`={{ $json.chunks }}`. Baris kosong dibuang, dan maksimal 256 teks per job (gateway bisa membatasi lebih kecil
lewat `EMBED_MAX_INPUTS` / `EMBED_MAX_INPUT_CHARS`). Opsi yang tersedia: `Model`, `Metadata (JSON)`,
`Custom Job ID`, `Fail on Job Failure`. Keluarannya berisi `output_type: "embedding"`, `embedding` (satu vektor
per teks, urutannya sama dengan input), dan `dim`. Hasil yang besar diambil gateway dari stream, jadi
`result_stored: false` tetap normal.

Keluaran per item:

```json
{
  "job_id": "n8n-mbz4k2-1a2b3c4d",
  "status": "completed",
  "output": "Tokyo",
  "model": "gpt-oss-20b",
  "finish_reason": "stop",
  "usage": { "completion_tokens": 53, "prompt_tokens": 77, "total_tokens": 130 },
  "duration_ms": 4368,
  "attempts": 1,
  "error": null,
  "output_type": "text",
  "embedding": null,
  "dim": null,
  "result": { "...": "hasil lengkap dari worker, termasuk metadata" }
}
```

Metadata job otomatis berisi `source: "n8n"`, `workflow_id`, `execution_id`, dan nama node, sehingga job di
log worker atau DLQ bisa dilacak ke eksekusi n8n-nya.

### Perilaku yang perlu diketahui
- **Idempotent.** Isi `Custom Job ID` dengan nilai stabil, misalnya `={{ 'n8n-' + $execution.id + '-' + $itemIndex }}`.
  Retry node atau workflow dengan ID yang sama mengembalikan jawaban tersimpan tanpa menjalankan model lagi.
  Kalau dikosongkan, node membuat ID acak.
- **Job gagal.** Status `failed` berarti job dipindahkan ke DLQ, misalnya `max_tokens` habis untuk reasoning
  atau timeout berulang. Secara default node melempar error dengan alasan dari worker. Matikan
  `Fail on Job Failure` untuk menerimanya sebagai item biasa, atau pakai *On Error → Continue* di pengaturan node.
- **Wait Timeout habis.** Job tetap berjalan di antrean. Node berhenti dengan error yang menyebut `job_id`,
  dan jawabannya bisa diambil nanti dengan operasi **Get**.
- **Gateway sementara mati** (NATS restart/redeploy, HTTP 503). Node menunggu sesuai `Retry-After` lalu
  mengulang dengan `job_id` yang sama, sehingga tidak ada job ganda. Sejak 0.3.2 hal yang sama berlaku bila
  container gateway sendiri sedang restart (koneksi ditolak/putus, mis. `ECONNREFUSED`), dengan jeda 5 detik dan
  batas waktu yang sama (Wait Timeout, minimal 30 detik).
- **Model reasoning** (gpt-oss, qwen3) memakai token untuk berpikir dulu. Pakai `Max Tokens` ≥ 1024.
- **AI Agent.** Node bisa dipakai sebagai tool AI Agent n8n (`usableAsTool`).

## Credentials

Buat credential **AI Queue API**:

| Field | Isi |
|---|---|
| Gateway URL | Alamat gateway, mis. `http://<docker-host>:8088` (tanpa `/v1`) |
| API Key | Nilai `GATEWAY_API_KEY` pada stack worker |

Tombol **Test** memanggil `GET /v1/jobs/n8n-credential-check`. Hasilnya:
- key benar → *Connection successful*;
- key salah → *API key rejected*;
- gateway tidak bisa menjangkau NATS → pesan 503.

## Instalasi

Paket belum dipublikasikan ke npm. Pasang dari source di instance n8n self-hosted:

```bash
npm ci && npm run build && npm pack          # → n8n-nodes-ai-queue-<versi>.tgz
```

Lalu, di dalam volume data n8n (`/home/node/.n8n`):

```bash
mkdir -p /home/node/.n8n/nodes && cd /home/node/.n8n/nodes
npm install /path/ke/n8n-nodes-ai-queue-<versi>.tgz
```

Restart container n8n. Node **AI Queue** akan muncul di panel node.

Setelah dipublikasikan ke npm, cara pemasangannya cukup *Settings → Community Nodes → Install* dengan nama
`n8n-nodes-ai-queue`.

## Pengembangan

```bash
npm ci
npm run lint      # aturan resmi @n8n/node-cli (community node)
npm test          # build + uji logika tunggu/ulang gateway (node:test)
npm run dev       # n8n lokal dengan node ini, hot reload
```

Logika gateway (long-poll, 503/Retry-After, 401/404) ada di `nodes/AiQueue/client.ts` dan diuji tanpa n8n.
Node ini juga sudah diuji di n8n 2.49.9 terhadap gateway live. Skenario yang lulus: Run, Run ulang dengan ID
sama (tersimpan, 14 ms), Submit lalu Get, Messages, job gagal (`max_tokens` 8) dengan dan tanpa error,
key salah, serta tes credential. Versi 0.2.0 (Job Kind, Embedding) baru diuji lewat `npm test`, dan pengujian di
n8n live dilakukan saat rollout V3.

## Lisensi

[MIT](LICENSE). n8n mensyaratkan lisensi MIT untuk community node. Worker-nya sendiri berlisensi Apache-2.0.
