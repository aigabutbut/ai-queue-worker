# ai-queue-worker

[![CI](https://github.com/aigabutbut/ai-queue-worker/actions/workflows/ci.yml/badge.svg)](https://github.com/aigabutbut/ai-queue-worker/actions/workflows/ci.yml)

Worker Python asinkron yang mengambil job AI dari **NATS JetStream** (`jobs.ai.process`), meneruskannya ke
**llama.cpp** (`/v1/chat/completions`, OpenAI-compatible), lalu menyimpan hasil ke file JSON dan/atau
mem-publish ke `jobs.ai.completed`. Kegagalan berulang & llama.cpp yang mati dilaporkan ke Telegram.

```
Producer/agents ──► NATS JetStream (AI_JOBS, durable pull consumer)
                         │
                         ▼
                  ai-queue-worker ──► JetStream KV AI_JOB_STATE (idempotency)
                  │  validasi → klaim (CAS) → LLM semaphore → llama.cpp (retry + timeout)
                  │
                  ├─► file /data/results/<job_id>.json   ┐ hasil durabel → ack
                  ├─► jobs.ai.completed (PubAck)          ┘
                  ├─► jobs.ai.dlq (PubAck → term)  gagal permanen / percobaan habis
                  └─► Telegram (non-kritis)
```

## Kontrak sistem

1. **Delivery guarantee: at-least-once.** Idempotency berbasis `job_id` mencegah inference ulang untuk job
   yang sudah selesai, tetapi inference + penyimpanan hasil bukan transaksi atomik. Konsumen
   `jobs.ai.completed` **wajib** dedup berdasarkan `job_id`. Publish hasil memakai header
   `Nats-Msg-Id: result-<job_id>` (dedup JetStream dalam `duplicate_window`).
2. **Sumber kebenaran status job: JetStream KV** bucket `AI_JOB_STATE` (key = `job_id`, TTL default 7 hari).
   Status: `processing` (dengan lease) → `retry_wait` → `completed` | `failed`. Status `queued` milik
   producer/stream, bukan ditulis worker.
3. **NATS ownership:** worker **tidak pernah mengubah stream yang sudah ada**. Stream wajib ada dan
   mencakup `NATS_SUBJECT`; `NATS_ENSURE_STREAM=true` menambah validasi (subject completed/DLQ harus
   ditangkap stream). Stream hanya dibuat jika `NATS_CREATE_STREAM_IF_MISSING=true` (untuk dev).
   Yang dikelola worker: consumer durable `NATS_DURABLE` (create-or-update) dan bucket KV.

## Format pesan

**Job** (`jobs.ai.process`):

```json
{
  "schema_version": 1,
  "job_id": "3f2a9c1e-arsitek-001",
  "prompt": "Ringkas arsitektur NATS JetStream",      // atau "messages": [{"role":"user","content":"..."}]
  "system_prompt": "Jawab singkat dalam Bahasa Indonesia",
  "model": null,
  "params": {"temperature": 0.7, "max_tokens": 512},
  "metadata": {"agent": "architect"}
}
```

- `job_id`: `^[A-Za-z0-9][A-Za-z0-9_-]{0,127}$` (dipakai sebagai key KV & nama file).
- Isi tepat salah satu dari `prompt` / `messages`.
- `params` yang diizinkan: `temperature, top_p, top_k, max_tokens, stop, seed, presence_penalty,
  frequency_penalty, reasoning_effort` (`none`…`max`, diteruskan apa adanya); field lain ditolak. `max_tokens` ≤ `LLM_MAX_TOKENS_CAP`.
- Ukuran payload ≤ `MAX_PAYLOAD_BYTES`.
- **Schema 2 (V3)** menambah `kind` (nama rute, lihat [Rute & jenis job](#rute--jenis-job)), `task`
  (`chat` | `embedding`, kosong = chat), dan `input` (daftar teks, maks. 256, hanya untuk `embedding`). Field ini
  hanya sah dengan `"schema_version": 2`; job v1 yang memuatnya ditolak.
- **Schema 3** menambah `data_class` (`sensitive` | `normal`, kosong = `sensitive`) dan `source_client` (ditulis
  gateway). Lihat [Kebijakan data & rute cloud](#kebijakan-data--rute-cloud).
- **Embedding:** `{"schema_version": 2, "job_id": "...", "task": "embedding", "input": ["teks 1", "teks 2"]}`
  memanggil `POST {LLM_BASE_URL}/v1/embeddings` (llama-server `--embedding` dengan `--pooling` selain `none`),
  dengan retry, error, dan gate yang sama dengan chat. Batas: `EMBED_MAX_INPUTS` (default 256) teks per job dan
  `EMBED_MAX_INPUT_CHARS` (default 8192) per teks; lebih dari itu → DLQ `invalid_job`.

**Hasil** (`jobs.ai.completed` dan `OUTPUT_DIR/<job_id>.json`): `job_id, status, output, output_type, model,
finish_reason, usage, attempt, llm_attempts, duration_ms, worker_id, completed_at, metadata`. Hasil embedding:
`schema_version: 2`, `output_type: "embedding"`, `output: ""`, `embedding` (satu vektor per teks `input`, urutan
sama), dan `dim`.

**Hasil besar** (JSON status + hasil > `KV_MAX_RESULT_BYTES`, mis. embedding banyak teks): urutannya **sink dulu**
(file dan/atau NATS, idempotent per `job_id`), lalu KV `completed` dengan `result_ref` = `{file, subject,
stream_seq, size, sha256}` (tanpa hasil), lalu ack. Redelivery job itu mengirim ulang hasil dari file atau dari
pesan di stream (diverifikasi sha256), bukan sekadar ack. Gateway `GET /v1/jobs/{id}` juga membaca hasilnya dari
stream. Hasil yang muat di KV tetap memakai urutan lama (KV dulu, lalu sink). **Konsumen `jobs.ai.completed`
harus siap menerima hasil ganda** untuk jalur ini: bila KV gagal ditulis setelah sink (NATS putus, job diambil alih),
redelivery mengirim hasil lagi. Dedup pakai `job_id`.

**DLQ** (`jobs.ai.dlq`): `job_id, reason, error, attempts, delivery_count, worker_id, original_subject,
stream_sequence, original_payload, failed_at`.

## Semantik retry & kegagalan

| Kondisi | Tindakan |
|---|---|
| HTTP 408/425/429/5xx, timeout/koneksi | Retry HTTP dengan exponential backoff + jitter (maks `LLM_MAX_RETRIES`, menghormati `Retry-After`) |
| Koneksi ditolak / HTTP 503 (model dimuat) setelah retry | Gerbang LLM ditutup, job ditunda tanpa dihitung percobaan, fetch dijeda sampai `/health` 200 |
| HTTP 4xx lainnya dari llama.cpp | Gagal permanen → DLQ |
| Jawaban kosong karena `max_tokens` habis (`finish_reason=length`, biasanya untuk reasoning) | Gagal permanen → DLQ dengan saran menaikkan `max_tokens` |
| Payload/schema tidak valid | DLQ |
| Retry HTTP habis | `nak(delay)` dengan backoff (`NATS_NAK_DELAY_BASE`·2ⁿ, maks `NATS_NAK_DELAY_MAX`) |
| `JOB_TIMEOUT` terlampaui dan `/health` llama.cpp tetap 200 | Diulang maks `JOB_TIMEOUT_MAX_RETRIES` kali (default 1), lalu DLQ `retries_exhausted:timeout` dengan saran mengurangi `max_tokens` / menaikkan `JOB_TIMEOUT` |
| `JOB_TIMEOUT` terlampaui saat llama.cpp down / memuat ulang model | Diperlakukan seperti llama.cpp mati: ditunda, **tidak** dihitung percobaan maupun timeout |
| Percobaan ke-`MAX_PROCESSING_ATTEMPTS` gagal, atau delivery terakhir JetStream | DLQ |
| Slot inference penuh > `LLM_QUEUE_TIMEOUT` | `nak` — tidak dihitung sebagai percobaan |
| Sink gagal setelah hasil tersimpan di KV | `nak` → redelivery mengirim ulang hasil dari KV **tanpa inference** |

- **llama.cpp mati / memuat model** (koneksi ditolak atau HTTP 503): bukan kesalahan job. Worker menutup
  "gerbang" LLM — berhenti mengambil pesan baru (tetap aman di stream), job yang sudah dipegang menunggu
  hingga `LLM_QUEUE_TIMEOUT`, lalu di-`nak(LLM_UNAVAILABLE_NAK_DELAY)` **tanpa** menghitung percobaan.
  Health check `/health` dicek tiap `LLM_DOWN_POLL_INTERVAL` detik selama turun dan membuka gerbang
  begitu 200. Batas akhirnya `NATS_MAX_DELIVER` (default 10) delivery per pesan.
- **Timeout ≠ llama.cpp down.** Setelah `JOB_TIMEOUT`, worker mengecek `/health`. Hanya timeout saat
  server sehat (job memang terlalu panjang) yang dihitung; jumlahnya disimpan di KV (`timeouts`) sehingga
  tetap berlaku lintas restart/worker. Dengan default, job yang selalu terlalu lama memakai GPU paling
  banyak 2× `JOB_TIMEOUT`, bukan `MAX_PROCESSING_ATTEMPTS`×.
- Dua lapis retry terpisah: `llm_attempt` (HTTP, di dalam satu delivery) dan `attempt` (pemrosesan,
  dihitung di KV, lewat redelivery JetStream). `MAX_PROCESSING_ATTEMPTS < NATS_MAX_DELIVER` divalidasi
  saat start.
- **Urutan DLQ:** publish DLQ → tunggu PubAck → KV `failed` → `term()`. Jika publish DLQ gagal, pesan
  **tidak** di-term (di-`nak`) dan alert dikirim.
- **Job yang ditolak sebelum diklaim** (`invalid_job`, `wrong_route`, `policy_violation`): status KV `queued`
  dari gateway diganti `failed` (CAS), jadi `GET /v1/jobs/{id}` langsung terminal dan klien tidak menunggu
  sampai timeout. Status lain (milik worker lain) tidak pernah ditimpa, dan job tanpa status tidak dibuatkan.
  Untuk `invalid_job`, `job_id` di DLQ diisi bila payload masih JSON dengan `job_id` sah.
- Advisory `$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.<stream>.<durable>` di-log + alert sebagai jaring
  pengaman.

### Konfigurasi per model (homelab, RTX 3060 Ti 8 GB)

| | gpt-oss-20b | qwen3-30b-a3b |
|---|---|---|
| Kecepatan terukur | ~30 token/s | ~12,5 token/s |
| `JOB_TIMEOUT` | 300 | 600 (titik awal, belum hasil benchmark timeout) |
| `LLM_READ_TIMEOUT` | 290 | 540 |
| `JOB_TIMEOUT_MAX_RETRIES` | 1 | 1 |
| `params.max_tokens` dari agent | ≥ 1024 | ≥ 1024 |

Jaga `LLM_READ_TIMEOUT` sedikit di bawah `JOB_TIMEOUT`: permintaan non-streaming baru dibalas setelah generasi
selesai, jadi read timeout yang terlalu kecil memutus jawaban panjang lalu memicu retry HTTP yang memulai generasi
dari awal. Terukur: gpt-oss-20b ±30 token/s untuk prompt pendek, tetapi ±17 token/s dengan prompt ±4–9 ribu token
(pemakaian agent), sehingga jawaban 3000–4000 token butuh 180–240 detik. Kedua model reasoning
bisa menghabiskan `max_tokens` kecil untuk berpikir; di bawah ~1024 job berakhir di DLQ dengan pesan
`max_tokens (N) habis…`.

## Concurrency, backpressure & GPU

- `WORKER_CONCURRENCY` — job in-flight per instance. Loop hanya `fetch(batch = slot kosong)`, dan
  consumer memakai `max_ack_pending = NATS_MAX_ACK_PENDING` (default = `WORKER_CONCURRENCY`).
- `LLM_MAX_CONCURRENCY` — inference aktif bersamaan (semaphore). Samakan dengan `--parallel` llama.cpp
  dan kapasitas VRAM (mis. GPU 8 GB + model 9B → `1`).
- Heartbeat `in_progress()` berjalan sejak pesan diterima (termasuk saat menunggu semaphore) setiap
  `NATS_ACK_WAIT/4` detik.
- Klaim KV memakai CAS + lease, dan setiap tulis status setelah klaim berpagar revisi KV: worker yang
  kehilangan kepemilikan (beku, terputus, lease habis) tidak bisa menimpa status atau mengirim hasil
  kedua (metric `ai_worker_fenced_total`). Lease (`JOB_LEASE_SECONDS`, default max(30, 3 × `NATS_ACK_WAIT`/4)
  detik) diperpanjang heartbeat, jadi worker yang mati kehilangan job-nya dalam ±45 detik. Beberapa
  instance boleh berbagi satu durable mulai v2, lihat [Menjalankan beberapa instance](#menjalankan-beberapa-instance).

## Menjalankan beberapa instance

Mulai v2 beberapa instance boleh memakai `NATS_DURABLE` + `NATS_SUBJECT` yang sama:

- **`WORKER_ID` wajib unik per instance.** Setiap instance mendaftar di KV `AI_WORKERS` (key =
  `WORKER_ID`, diperbarui tiap `REGISTRY_INTERVAL` = 15 s, kedaluwarsa setelah 3× interval). Instance
  kedua dengan ID yang sama dan masih hidup **gagal start** (exit 1, "WORKER_ID … dipakai instance lain").
  Restart setelah crash dengan ID yang sama tetap jalan: ia menunggu satu interval, lalu mengambil alih
  catatan yang tidak lagi diperbarui. Registry hanya untuk keunikan ID dan observabilitas; takeover job
  tetap lewat lease + pagar.
- **`NATS_MAX_ACK_PENDING` = Σ `WORKER_CONCURRENCY`** semua instance. Consumer dipakai bersama dan nilai
  ini hanya **naik** (ratchet): instance dengan concurrency kecil tidak mengecilkannya. Untuk
  menurunkannya, hapus consumer secara manual (`nats consumer rm AI_JOBS <durable>`) lalu start ulang
  worker. Perbedaan `filter_subject`/`ack_wait`/`max_deliver` antar-instance dicatat sebagai warning;
  instance yang terakhir start yang menang, jadi samakan setting-nya.
- **Gatus per instance:** `GATUS_EXTERNAL_KEY=vm-docker_ai-queue-worker-{worker_id}` membuat satu
  external endpoint per instance. Placeholder `{worker_id}` hanya diterima bila `WORKER_ID` diset
  eksplisit (hostname container bisa berubah).
- Metric `ai_worker_info{worker_id,version,subject,durable}` = 1 membedakan instance di Prometheus.

### Asumsi & batasan

- Lease job dan registry memakai **jam dinding host**. Asumsinya NTP aktif di semua host, dan lease
  (≥ 30 s) jauh lebih besar dari selisih jam (≥ 10×).
- Kebenaran status job dijaga pagar CAS: paling banyak satu hasil per `job_id` yang tercatat dan dikirim.
  Inference bisa saja berjalan dua kali saat takeover (worker lama beku lalu bangun), tetapi hasil kedua
  dibuang.
- Tanpa slot pool, `LLM_MAX_CONCURRENCY` adalah semaphore **per instance**: dua instance ke backend
  llama.cpp yang sama bisa menjalankan 2 × `LLM_MAX_CONCURRENCY` request. Untuk membatasi lintas
  instance, nyalakan [slot pool](#concurrency-sadar-resource-slot-pool).

## Concurrency sadar-resource (slot pool)

Sumber daya yang benar-benar terbatas adalah **slot inference backend** (llama.cpp `--parallel`, GPU).
Dengan `SLOT_POOL_ENABLED=true`, semua instance yang menunjuk ke backend yang sama berbagi kapasitas
lewat KV `AI_LLM_SLOTS`:

- **`BACKEND_ID` wajib** dan harus sama untuk instance yang memakai backend yang sama, berbeda untuk GPU
  lain (pola `^[a-z0-9][a-z0-9-]{0,47}$`, mis. `vm100-gptoss`, `pc-qwen`). Tidak ada default.
- **Kapasitas** disimpan sekali di key `<backend_id>.cap`. Instance pertama mengisinya dari
  `LLM_BACKEND_SLOTS`, atau dari `GET {LLM_BASE_URL}/slots` (jumlah slot), atau 1. Config menang atas
  discovery; kalau keduanya berbeda hanya muncul warning. Instance yang start dengan `LLM_BACKEND_SLOTS`
  berbeda menimpa nilai bersama (CAS + warning), instance lain ikut membacanya saat acquire.
- Setiap job memegang satu slot `<backend_id>.<n>` (`{holder, nonce, job_id, lease_until, acquired_at}`)
  dari sebelum fetch sampai ack/nak/DLQ/cancel. Lease `SLOT_LEASE_SECONDS` (default max(30, 3 ×
  `NATS_ACK_WAIT`/4)) diperpanjang heartbeat. Slot instance yang mati bebas lagi setelah lease habis.
  Semua tulis memakai CAS, jadi instance yang kehilangan slot tidak bisa membebaskan slot milik orang lain.
- Satu instance memegang paling banyak `min(WORKER_CONCURRENCY, LLM_MAX_CONCURRENCY)` slot; semaphore
  lokal dilewati. **Fairness:** instance mengambil slot lalu `fetch(batch=1)` dengan timeout
  `SLOT_FETCH_TIMEOUT` (0,1 s). Antrean kosong → slot langsung dilepas dan instance tidur
  `SLOT_IDLE_BACKOFF`–2×`SLOT_IDLE_BACKOFF` detik, jadi instance yang idle tidak menahan GPU.
- **Handoff antar-instance sibuk:** instance yang mendapati pool penuh *dan* durable-nya masih punya pesan
  (`num_pending > 0`) menulis petunjuk `<backend_id>.want` (CAS, tidak menimpa penunggu lain yang masih
  segar). Selama petunjuk instance lain masih segar, instance lain tidak mencoba slot dan mengalah satu
  putaran, sehingga instance yang baru selesai tidak langsung merebut slotnya lagi (tanpa ini, di homelab 12/12
  job jatuh ke satu instance). Petunjuk dikosongkan saat penunggu mendapat slot dan kedaluwarsa sendiri setelah
  3 × `SLOT_POLL_INTERVAL` + 1 dtk bila penunggunya mati. Biaya: saat dua instance bergantian, ada jeda
  ≤ satu putaran polling per handoff.
- Metric: `ai_worker_backend_slots{backend_id}`, `ai_worker_backend_slots_discovered{backend_id}` (-1 =
  tidak diketahui), `ai_worker_slots_held`, `ai_worker_slot_wait_seconds`, `ai_worker_slot_lost_total`.

**Batasan (AP / best-effort).** Dalam kondisi normal concurrent backend ≤ kapasitas. Saat partisi
jaringan atau jam host meleset, instance yang terputus bisa kehilangan slot sementara request-nya tetap
berjalan (tidak dibatalkan), sehingga concurrent sesaat bisa mencapai kapasitas + 1 selama paling lama
`SLOT_LEASE_SECONDS`. Hasil job tetap benar karena dijaga pagar job (`ai_worker_fenced_total`). Slot
pool **bukan pengganti** `--parallel` llama.cpp; tetap set `--parallel` sesuai VRAM. Asumsi jam sama
dengan lease job: NTP aktif, `SLOT_LEASE_SECONDS` ≥ 10 × selisih jam antar host.

| Variabel | Default | Keterangan |
|---|---|---|
| `SLOT_POOL_ENABLED` | `false` | `false` = perilaku v1 (fetch `batch=free` + semaphore lokal) |
| `BACKEND_ID` | — | wajib bila slot pool aktif |
| `NATS_SLOTS_BUCKET` | `AI_LLM_SLOTS` | KV bucket slot |
| `NATS_QUOTA_BUCKET` | `AI_CLOUD_QUOTA` | KV kuota harian rute cloud (dibuat worker rute ber-`cloud_quota`) |
| `QUOTA_TZ` | `Asia/Jakarta` | zona waktu pergantian hari kuota cloud |
| `LLM_BACKEND_SLOTS` | kosong | kapasitas backend; kosong = `GET /slots`, lalu 1 |
| `LLM_HEALTH_PATH` | `/health` | path health backend (gate dibuka hanya oleh 200) |
| `LLM_503_IS_LOADING` | `true` | 503 = backend memuat model (ditunda, tidak dihitung); `false` untuk proxy cloud |
| `LLM_STREAM` | `false` | `true`: chat dipanggil dengan stream (SSE) dan digabung di worker; wajib untuk 9router |
| `LLM_CONTINUE_MAX` | `0` | Jawaban terpotong (`finish_reason=length`, isi tidak kosong) dilanjutkan maks N kali (0–8) lalu digabung jadi satu output; 0 = mati. Lanjutan gagal (mis. konteks penuh) → kembalikan bagian yang sudah ada. Total waktu tetap dibatasi `JOB_TIMEOUT` |
| `LLM_CONTINUE_MODE` | `user` | `user`: jawaban parsial + pesan user "lanjutkan persis dari karakter terakhir" (teruji llama.cpp b13171, thinking on/off); `prefill`: hanya jawaban parsial sebagai pesan assistant terakhir, untuk backend yang meneruskan prefill (llama.cpp b13171 lewat chat API mulai dari awal → jangan) |
| `LLM_CANCEL_VERIFIED` | `false` | `true` = backend terbukti berhenti generate saat klien memutus koneksi; wajib bila rute worker punya `escalate.on` berisi `timeout` |
| `SLOT_LEASE_SECONDS` | max(30, 3 × `NATS_ACK_WAIT`/4) | harus ≥ 2 × interval heartbeat |
| `SLOT_POLL_INTERVAL` | `1` | jeda (+ jitter 0–50%) saat semua slot penuh |
| `SLOT_FETCH_TIMEOUT` | `0.1` | timeout `fetch(batch=1)` saat memegang slot |
| `SLOT_IDLE_BACKOFF` | `1` | tidur acak [x, 2x] detik saat antrean kosong |

## Rute & jenis job

V3 menjadikan **jenis job** (`kind`) konsep resmi. Tabel rute memetakan kind → subject NATS dan backend LLM
(`backend_id`). Topologi tetap **1 proses worker = 1 rute**; rute yang memakai GPU yang sama diberi `backend_id`
yang sama sehingga berbagi [slot pool](#concurrency-sadar-resource-slot-pool). Routing dilakukan produsen (gateway).

Tabel rute (`ROUTES_JSON` berisi JSON, atau `ROUTES_FILE` berisi path), contoh
[examples/routes.example.json](examples/routes.example.json):

```json
{"general": {"subject": "jobs.ai.process",       "backend_id": "vm100-gptoss", "task": "chat"},
 "coding":  {"subject": "jobs.ai.kind.coding",   "backend_id": "pc-qwen",      "task": "chat"}}
```

- `kind`: `^[a-z][a-z0-9-]{1,31}$`; nama `completed`, `dlq`, `kind`, `events` dicadangkan.
- `subject`: `jobs.ai.kind.<kind>`, kecuali alias lama `jobs.ai.process` (hanya rute `general`) dan
  `jobs.ai.heavy` (hanya rute `heavy`). Subject harus tercakup `NATS_STREAM_SUBJECTS` (default `jobs.ai.>`), jadi
  stream tidak perlu diubah. Subject hasil/DLQ dan antar-rute yang sama ditolak.
- Tabel tidak valid → proses gagal start (konfigurasi tidak valid, exit 2).

**Gateway.** `POST /v1/jobs` dengan `kind` dipublish ke subject rute itu; tanpa `kind` ke rute `DEFAULT_KIND`
(default `general`), jadi klien lama tidak berubah. Kind tidak dikenal → 400. Body yang memakai `kind`/`task`/`input`
tanpa `schema_version` dikirim sebagai schema 2; tanpa field itu payload tetap v1 murni (juga bila `"kind": null`).
Gateway **tanpa** tabel rute berperilaku seperti v2.0.0 (publish ke `NATS_SUBJECT`) dan menolak body ber-`kind`
dengan 400. `GET /v1/routes` (perlu key) menampilkan daftar rute.

**Worker.** Subject dan durable tetap dari `NATS_SUBJECT` / `NATS_DURABLE`. `WORKER_ROUTE` (opsional) menyatakan
rute yang dilayani; bila tabel rute juga diisi, worker **gagal start** kalau subject (atau `BACKEND_ID`) tidak sama
dengan rute itu. Tanpa `WORKER_ROUTE`, rute diturunkan dari tabel (rute yang subject-nya = `NATS_SUBJECT`). Job
ber-`kind` untuk rute lain → DLQ `wrong_route`; job tanpa `kind` diterima di subject mana pun (klien v1 lewat alias);
worker tanpa informasi rute menerima `kind` apa pun.

**Urutan rollout:** semua worker harus menjalankan versi yang menerima schema 2 **sebelum** produsen mana pun
mengirim schema 2. Worker v2.0.0 mengirim job schema 2 ke DLQ `invalid_job`.

### Kebijakan data & rute cloud

Rute bisa diarahkan ke backend cloud (proxy OpenAI-compatible, mis. 9router). Supaya data sensitif tidak terkirim
ke cloud karena salah pilih `kind`, ada tiga lapis rem salah konfigurasi. Ini **bukan** DLP: isi payload tidak
dipindai.

1. **Rute:** `provider` (`local` default | `cloud`) dan `data_class` (`sensitive` default | `normal`). Rute `cloud`
   wajib `data_class: normal` dan subject `jobs.ai.cloud.<nama>`; rute lokal tidak boleh memakai prefix itu
   (prefix terpisah memudahkan ACL NATS).
   ```json
   "cloud-analysis": {"subject": "jobs.ai.cloud.analysis", "backend_id": "9router",
                      "provider": "cloud", "data_class": "normal"}
   ```
2. **Job:** `data_class` per job (schema 3), kosong = `sensitive`. Job ke rute cloud wajib `"data_class": "normal"`.
   Gateway menolaknya dengan 403 `policy_violation`; worker cloud mengirimnya ke DLQ `policy_violation` (untuk
   produsen yang publish langsung ke NATS) tanpa memanggil backend.
3. **Klien gateway:** `GATEWAY_CLIENTS_JSON` memberi tiap klien key sendiri dan daftar kind yang boleh dipakai.
   ```json
   {"n8n-cloud": {"key_sha256": "<sha256 hex dari key>", "kinds": ["*", "cloud-analysis"]}}
   ```
   `"*"` = semua kind **lokal**; kind cloud harus disebut satu per satu. Hanya hash key yang disimpan
   (`printf %s "$KEY" | sha256sum`). `GATEWAY_API_KEY` lama tetap berlaku sebagai klien `default` dengan `["*"]`,
   jadi klien lama tidak pernah bisa mengirim ke cloud. Gateway menulis `source_client` (nama klien) ke job
   schema 3 dan ke hasilnya untuk audit; nilai `source_client` dari klien ditimpa.

Worker cloud diset `LLM_PROVIDER=cloud` dan `WORKER_ROUTE`; worker gagal start bila `LLM_PROVIDER` tidak sama
dengan `provider` rutenya, atau bila `LLM_PROVIDER=cloud` tanpa tabel rute.

**Urutan rollout schema 3:** gateway & worker versi baru dulu dengan `ROUTES_JSON` lama (`Route` dan `JobRequest`
menolak field yang tidak dikenal, jadi versi lama gagal start dengan rute ber-`provider`), baru tambahkan rute cloud,
baru produsen mengirim `data_class`. Worker versi lama mengirim job schema 3 ke DLQ `invalid_job`.

### Hybrid lokal–cloud (eskalasi)

Model lokal tetap pilihan utama; cloud hanya cadangan untuk job yang **boleh** ke cloud. Langkah 13.3 menyiapkan
tabel rute dan schema; worker yang menjalankan hand-off menyusul (13.4: `length`/`timeout`, 13.6: backend lokal
mati). Sampai itu, field ini hanya divalidasi dan ditampilkan di `GET /v1/routes`.

```json
"general": {"subject": "jobs.ai.process", "backend_id": "vm100-gptoss", "data_class": "normal",
            "escalate": {"to_kind": "cloud-analysis", "after_s": 120, "on": ["length"]}},
"cloud-analysis": {"subject": "jobs.ai.cloud.analysis", "backend_id": "9router", "provider": "cloud",
                   "data_class": "normal", "cloud_quota": {"per_day": 200}}
```

- **Rute** (gagal start bila salah): `escalate` hanya di rute lokal ber-`data_class: normal`; `to_kind` wajib rute
  cloud dengan `task` sama dan tanpa `escalate` sendiri (tanpa rantai); `on` ⊆ `timeout`, `length` (tanpa ganda);
  `after_s` > 0; `on_down_s` (13.6): backend lokal tidak sehat selama N
  detik saat job masuk → gateway mengirim job itu langsung ke `to_kind` (syarat sama: `escalate_on_fail` dan
  `data_class: normal`; job yang sudah di antrean tetap menunggu). `cloud_quota.per_day` ≥ 1 hanya di
  rute cloud.
- **Kuota cloud (13.5):** worker rute ber-`cloud_quota` memesan 1 unit di KV `AI_CLOUD_QUOTA` (key
  `<kind>.<YYYYMMDD>`, hari menurut `QUOTA_TZ`) **setelah** klaim job dan gate backend, tepat sebelum memanggil
  cloud. Kuota habis → DLQ `cloud_quota_exhausted` (status `failed`). Konservatif: yang dihitung reservasi, bukan
  panggilan sukses, dan reservasi tidak pernah dikembalikan (paling banyak bocor 1 unit per job yang gagal). Job yang
  sama tidak pernah dihitung dua kali (redelivery, hand-off 13.4). KV tidak terbaca → job ditunda tanpa menghitung
  percobaan (tidak memanggil cloud tanpa reservasi). `GET /v1/routes` menampilkan `quota_today`
  (`used`, `remaining`, `reserved_unconsumed`; `null` bila bucket belum ada). Metrik `ai_cloud_quota_used`,
  `ai_cloud_quota_reserved_unconsumed`, `ai_cloud_quota_exhausted_total` (label `kind`).
- **Worker rute itu saja:** `escalate.after_s` < `JOB_TIMEOUT`, dan `on` berisi `timeout` butuh
  `LLM_CANCEL_VERIFIED=true` (pemilik menyatakan backend berhenti generate saat klien memutus koneksi, fakta F8),
  agar GPU lokal tidak terus bekerja sementara cloud mengerjakan job yang sama.
- **Job (schema 3):** `routing: {"escalate_on_fail": true}` = job boleh dieskalasi; wajib `data_class: "normal"`
  (job sensitif tidak pernah dieskalasi). `escalated_from`, `escalate_reason` (`local_timeout` | `local_length` |
  `local_down`) dan `local_attempts` hanya ditulis worker saat hand-off; gateway menolaknya dari klien (400). Hasil,
  DLQ dan status KV membawa field yang sama (`null` di job biasa); status KV juga `escalated_to`.
- **Hand-off (13.4):** worker rute lokal ber-`escalate` mengoper job ber-`routing.escalate_on_fail` bila
  (a) `timeout`: inference lokal melewati `after_s` → dibatalkan (koneksi ditutup, butuh `LLM_CANCEL_VERIFIED`), atau
  (b) `length`: isi kosong + `finish_reason=length` (dulu langsung DLQ). Isi yang ada + `length` tetap selesai lokal;
  llama.cpp down **bukan** alasan eskalasi (ditunda seperti biasa). Urutan: reservasi kuota rute tujuan → CAS status
  KV ke `queued` (`worker_id="handoff"`, `attempts` direset, `escalated_*` + `local_attempts` terisi; heartbeat
  berhenti menulis) → publish salinan job (`kind` = rute cloud, `escalate_on_fail=false`, `Nats-Msg-Id:
  handoff-<job_id>`) → ack. Kuota habis / KV kuota mati → tidak dioper, job lanjut perilaku lama (retry lokal / DLQ).
  Publish gagal → pesan asli di-nak dan job bisa selesai lokal; CAS klaim menjamin satu `completed`. Worker cloud
  mengklaim dengan jatah attempt penuh; status akhir & hasil membawa `escalated_from` / `escalate_reason` /
  `local_attempts`. POST ulang job yang sudah dioper diteruskan gateway ke subject rute cloud. Metrik
  `ai_worker_escalated_total{from_kind,to_kind,reason}`, `ai_worker_escalation_skipped_total{reason}`. Event
  `escalated` menyusul bersama V4 8a. Worker tanpa `WORKER_ROUTE` yang melayani rute lewat `NATS_SUBJECT` kini juga
  divalidasi aturan `escalate` saat start.
- **Node n8n 0.3.1:** opsi **Escalate on Fail** (muncul bila Data Class = Normal, hanya operasi chat).
- **Urutan rollout:** (1) semua gateway & worker ke image baru dengan `ROUTES_JSON` lama, (2) baru isi `escalate` /
  `cloud_quota` (versi lama gagal start karena field tak dikenal), (3) baru produsen mengirim `routing` (worker lama
  mengirimnya ke DLQ `invalid_job`).

**Backend kedua + rute tambahan di Portainer.** [deploy/portainer-heavy.yml](deploy/portainer-heavy.yml) adalah
stack web editor untuk backend kedua (`worker-heavy` di `jobs.ai.heavy` + `gateway-heavy`) dengan service
`worker-route` yang mati secara default. Isi `ROUTES_JSON` (tabel yang sama dengan stack utama), `DEFAULT_KIND=heavy`
(gateway-heavy tetap mengirim job tanpa `kind` ke jalur berat), lalu `EXTRA_ROUTE=<kind>` dan
`EXTRA_ROUTE_REPLICAS=1`. `worker-route` memakai `BACKEND_ID` stack itu, sehingga berbagi slot dengan `worker-heavy`.

**Rute di backend sendiri (mis. embedding).** [deploy/portainer-route.yml](deploy/portainer-route.yml) adalah stack
web editor berisi satu worker saja untuk `ROUTE=<kind>` (subject `jobs.ai.kind.<kind>`, durable
`ai-queue-worker-<kind>`) dengan `LLM_BASE_URL`/`BACKEND_ID`/`LLM_BACKEND_SLOTS` sendiri. Job masuk lewat gateway
stack lain, jadi tambahkan rute itu ke `ROUTES_JSON` **semua** gateway dan ke stack ini. Contoh rute embedding
(llama.cpp `--embedding --pooling last`, 2 slot paralel):

```json
"embedding": {"subject": "jobs.ai.kind.embedding", "backend_id": "vm100-embed", "task": "embedding"}
```

Kirim job: `POST /v1/jobs` dengan `{"kind": "embedding", "task": "embedding", "input": ["teks 1", "teks 2"]}`.
`task` wajib dikirim klien (gateway tidak mengisinya dari rute); job chat ke rute embedding gagal di backend.

**Backend proxy OpenAI-compatible (bukan llama.cpp).** Worker memakai `GET /health` untuk membuka gate dan
menganggap HTTP 503 sebagai "model sedang dimuat" (job ditunda tanpa menghitung percobaan). Untuk proxy seperti
9router atau gateway cloud lain, atur di stack worker rute itu:

| Variabel | Default | Proxy cloud |
|---|---|---|
| `LLM_HEALTH_PATH` | `/health` | path health proxy, mis. `/api/health` |
| `LLM_503_IS_LOADING` | `true` | `false`: 503 = upstream gagal → error transient biasa (dihitung, backoff), gate tetap terbuka |
| `LLM_BACKEND_SLOTS` | kosong | **wajib diisi** (proxy tidak punya `GET /slots`) |
| `LLM_STREAM` | `false` | `true` untuk 9router (lihat di bawah) |

`ROUTE_SUBJECT` di `portainer-route.yml` mengganti subject default `jobs.ai.kind.<ROUTE>`.

**`LLM_STREAM=true`.** Worker meminta `stream: true` + `stream_options.include_usage`, membaca SSE, lalu
menggabungkannya menjadi bentuk respons non-stream. Validasi lain tetap sama (jawaban kosong, `finish_reason`,
retry, 4xx permanen). Stream yang berhenti tanpa `finish_reason`/`[DONE]` atau chunk `error` dianggap gagal
sementara (diulang). Alasan untuk 9router 0.5.128: klien non-stream membuat combo menganggap setiap tingkat
"kosong" sehingga semua tingkat dipanggil (dan ditagih) dan badan JSON diberi ekor `data: [DONE]`. Catatan:
`usage.cost` hanya ada bila backend mengirim chunk usage di akhir stream. Task embedding tidak terpengaruh.

**Melanjutkan pekerjaan yang terputus.** Dengan `LLM_STREAM=true`, jawaban yang sudah tertulis disimpan di status job
(`partial`, maks. 40.000 karakter, juga tiap heartbeat) saat percobaan gagal, timeout, dibatalkan, atau worker mati.
Percobaan berikutnya, termasuk hand-off ke cloud, meneruskannya. Job lain bisa meneruskan lewat `resume_text` (schema 3),
diisi dari `partial` di `GET /v1/jobs/{id}`; hasil akhirnya memuat teks lama dan sambungannya. Model yang tidak bisa
meneruskan (jawaban kosong, HTTP 400/413/422) diminta mengulang dari awal. Sambungan dimulai dari baris utuh terakhir; model yang
tetap menulis ulang dari awal menggantikan teks lama. Tanpa stream, atau bila model terputus saat
masih berpikir, tidak ada teks yang bisa diteruskan. Worker harus diperbarui sebelum gateway menerima `resume_text`.

**Rollback ke v2.0.0** (urutan terbalik, produsen dulu): kembalikan klien ke tanpa `kind`, kosongkan `ROUTES_JSON`
gateway, hentikan worker rute, lalu pindahkan job yang masih tertahan di `jobs.ai.kind.*` dengan
[scripts/drain_v2_to_v1.py](scripts/drain_v2_to_v1.py) (dry-run default, `--apply` untuk memindahkan). Skrip
membuang field v2, melewati job embedding dan job yang di KV sudah selesai, mem-publish ulang ke `--target`
(default `jobs.ai.process`), lalu menghapus pesan asli dari stream; durable rute tidak disentuh sehingga aman diulang.
Baru setelah itu pin worker ke v2.0.0.

## Graceful shutdown

`SIGTERM`/`SIGINT` → berhenti fetch → tunggu job berjalan hingga `SHUTDOWN_TIMEOUT` → job tersisa
dibatalkan, lease KV dilepas, pesan di-`nak()` (segera dikirim ulang) → `drain()` koneksi NATS.
Sinyal kedua membatalkan job segera. `stop_grace_period` di compose (75s) harus > `SHUTDOWN_TIMEOUT`.

## Menjalankan

```bash
cp .env.example .env          # isi NATS_URL, LLM_BASE_URL, Telegram
mkdir -p data/results && sudo chown 10001:10001 data/results   # UID user container
docker compose up -d --build
docker compose logs -f worker
```

### Deploy lewat Portainer

CI mem-publish image `ghcr.io/aigabutbut/ai-queue-worker` (tag `latest` dan `sha-<commit>`) setiap push ke
`main` yang lulus semua test. Jika package GHCR masih private, jadikan public (GitHub → Packages →
ai-queue-worker → Package settings) atau tambahkan registry `ghcr.io` beserta token `read:packages` di
Portainer → Registries.

1. Portainer → **Stacks → Add stack → Repository**
   - Repository URL: `https://github.com/aigabutbut/ai-queue-worker`, Reference: `refs/heads/main`
   - Compose path: `docker-compose.portainer.yml`
2. **Environment variables**: isi minimal `NATS_URL`, `LLM_BASE_URL`, `LLM_MODEL`, `WORKER_ID`, serta
   `TELEGRAM_BOT_TOKEN`/`TELEGRAM_CHAT_ID` — atau *Load variables from .env file* dari `.env.example`
   yang sudah diedit. Portainer menyimpannya sebagai `stack.env`, yang dibaca worker lewat `env_file`.
3. Deploy. Hasil file tersimpan di volume `ai-queue-worker-results`; metrics di port `METRICS_HOST_PORT`
   (default 9108).
4. Update: push ke `main` → tunggu CI hijau → di Stack klik **Pull and redeploy** (atau aktifkan
   *GitOps updates*). Pin versi tertentu dengan variabel `IMAGE_TAG=sha-<commit>`.

**Instance kedua (v2).** Compose berisi service `worker-b` yang mati secara default (`WORKER_B_REPLICAS=0`).
Untuk menyalakannya di stack yang sama:

1. Backup Environment stack dulu.
2. Di `stack.env` set `WORKER_ID` eksplisit (untuk `worker`), `SLOT_POOL_ENABLED=true`, `BACKEND_ID` (sama untuk
   kedua instance bila backend-nya sama, mis. `vm100-gptoss`), dan `NATS_MAX_ACK_PENDING` = Σ
   `WORKER_CONCURRENCY` kedua instance.
3. Set `WORKER_B_REPLICAS=1`, `WORKER_B_ID` (default `worker-b`), dan `METRICS_B_HOST_PORT` (default 9118;
   harus beda per stack di host yang sama), lalu **Pull and redeploy**.

`worker-b` selalu menyalakan slot pool; tanpa `BACKEND_ID` ia menolak start (exit 2). Rollback: set
`WORKER_B_REPLICAS=0` dan kembalikan env dari backup. Lihat [Menjalankan beberapa instance](#menjalankan-beberapa-instance).

Belum punya NATS? Tambahkan `docker-compose.nats.yml` di **Additional paths** stack: NATS 2.12.7 dengan
JetStream (volume `ai-queue-worker-nats-data`, port 4222 + monitoring 8222), lalu set
`NATS_URL=nats://nats:4222` dan `NATS_CREATE_STREAM_IF_MISSING=true`.

#### Login NATS (opsional, `NATS_AUTH_MODE`)

`docker-compose.nats.yml` punya dua mode: `open` (default, tanpa login seperti sebelumnya) dan `auth` (wajib
login, satu user per service dengan izin subject sendiri). Kata sandi diambil dari env stack, bukan dari repo;
pada mode `auth` NATS menolak start bila salah satunya kosong atau kurang dari 16 karakter
(`openssl rand -hex 24`).

| User | Env kata sandi (stack NATS) | Dipakai oleh | Boleh publish | Tidak boleh |
|---|---|---|---|---|
| `aiq-admin` | `NATS_ADMIN_PASSWORD` | skrip operasional (`drain_v2_to_v1.py`, `resilience_homelab.py`, `publish_job.py`) | semua | — |
| `aiq-worker` | `NATS_WORKER_PASSWORD` | semua worker & rute | `jobs.ai.completed`, `jobs.ai.dlq`, `jobs.ai.cloud.>` (hand-off eskalasi), API JetStream untuk `AI_JOBS` dan KV `AI_JOB_STATE` / `AI_WORKERS` / `AI_LLM_SLOTS` / `AI_CLOUD_QUOTA` | `jobs.ai.process`/rute lain, apa pun milik agent, hapus/purge stream & consumer |
| `aiq-gateway` | `NATS_GATEWAY_PASSWORD` | gateway HTTP | `jobs.ai.>` (job masuk), baca info/pesan `AI_JOBS`, KV `AI_JOB_STATE`, baca KV `AI_CLOUD_QUOTA` | `jobs.ai.completed`, `jobs.ai.dlq`, tulis KV kuota, hapus/purge |
| `agent-runner` | `NATS_RUNNER_PASSWORD` | agent-runner (VM sandbox) | `jobs.agent.completed`, `jobs.agent.dlq`, `AGENT_JOBS`, KV `AGENT_JOB_STATE`, dengar `ai.control.cancel` | `jobs.ai.>`, KV milik worker, hapus/purge |
| `aiq-supervisor` | `NATS_SUPERVISOR_PASSWORD` (opsional) | Supervisor (V4 Langkah 9) | baca registry/consumer/DLQ/slot/kuota/stream; tulis KV `AI_SUPERVISOR`, `AI_BACKENDS`; replay DLQ ke subject rute | publish DLQ/hasil, KV milik worker, sinyal cancel |
| `aiq-orchestrator` | `NATS_ORCHESTRATOR_PASSWORD` (opsional) | ai-orchestrator (V5, repo terpisah) | KV `ORCH_RUNS` / `ORCH_LEADER` saja (bucket dibuat admin: `scripts/ensure_orchestrator_kv.py`) | subject `jobs.>` / `ai.>`, KV pelaksana, membuat/hapus/purge stream |
| `agent-gateway` | `NATS_RUNNER_GATEWAY_PASSWORD` | gateway agent-runner | `jobs.agent.run`, baca `AGENT_JOBS` & KV `AGENT_JOB_STATE`, sinyal `ai.control.cancel` | hasil/DLQ, `jobs.ai.>` |

Klien membaca `NATS_USER` + `NATS_PASSWORD` (atau `NATS_TOKEN`); user + password hanya dikirim bila password
terisi. Compose sudah mengisi `NATS_USER` per service; cukup isi kata sandinya:
`NATS_WORKER_PASSWORD` / `NATS_GATEWAY_PASSWORD` (stack worker, termasuk `deploy/portainer-heavy.yml`) dan
`NATS_RUNNER_PASSWORD` / `NATS_RUNNER_GATEWAY_PASSWORD` (`deploy/agent-runner/.env`). `NATS_USER` /
`NATS_PASSWORD` lama tetap dipakai sebagai cadangan. Port monitoring 8222 (Gatus) tetap tanpa login.

Urutan aktivasi tanpa downtime:
1. Deploy versi ini dengan `NATS_AUTH_MODE=open` (perilaku sama; NATS menerima klien yang membawa kredensial).
2. Isi kata sandi di **semua** klien (setiap stack worker dan agent-runner), redeploy, pastikan semua tersambung
   (`/connz` di port 8222).
3. Isi kelima kata sandi di stack NATS dan set `NATS_AUTH_MODE=auth`, redeploy NATS. Klien tersambung ulang
   sendiri.
4. Cek log NATS: tidak boleh ada `Permissions Violation` / `Authorization Violation`.

Rollback: `NATS_AUTH_MODE=open` dan redeploy NATS; kata sandi di klien boleh tetap terisi.

Jika NATS atau llama.cpp berjalan sebagai container di network Docker lain pada host yang sama, aktifkan
blok `networks` di `docker-compose.portainer.yml` dan gunakan nama container-nya di `NATS_URL` /
`LLM_BASE_URL`. llama.cpp yang berjalan langsung di host VM dapat diakses lewat
`http://host.docker.internal:8080`.

Stream di NATS existing (sekali saja, oleh pemilik stream), contoh dengan `nats` CLI:

```bash
nats stream add AI_JOBS --subjects 'jobs.ai.>' --storage file --retention limits --dupe-window 2m --defaults
```

Uji lokal dengan NATS sementara:

```bash
# .env: NATS_URL=nats://nats:4222, NATS_CREATE_STREAM_IF_MISSING=true
docker compose --profile dev up -d --build
python scripts/publish_job.py --url nats://localhost:4222 --prompt "Halo" --wait
```

Pengembangan:

```bash
python -m venv .venv && . .venv/bin/activate
pip install -e '.[dev]'
pytest -q && ruff check src tests
```

### Uji end-to-end

`tests/e2e/` menjalankan **nats-server nyata**, fake llama.cpp + fake Telegram
([fake_llama.py](tests/e2e/fake_llama.py)), dan worker sebagai subprocess (`python -m ai_worker`).
Tidak ikut `pytest` biasa; butuh binary `nats-server` (di PATH atau lewat `NATS_SERVER_BIN`),
jika tidak ada test-nya di-skip.

```bash
curl -sSfL https://github.com/nats-io/nats-server/releases/download/v2.12.7/nats-server-v2.12.7-linux-amd64.tar.gz | tar xz -C /tmp
```

```bash
NATS_SERVER_BIN=/tmp/nats-server-v2.12.7-linux-amd64/nats-server pytest -m e2e -v
```

Skenario (±30 detik, berurutan dalam satu stack): job sukses (completed + file + KV), duplikat `job_id`
tanpa inference ulang, payload invalid → DLQ, 503 terus-menerus → 3 percobaan lalu DLQ + alert Telegram,
job lebih lama dari `ack_wait` dijaga heartbeat + alert pemulihan, metrics Prometheus, log JSON,
SIGTERM menyelesaikan job berjalan (< 10 detik), shutdown timeout → job di-nak dan diselesaikan worker
berikutnya, dan consumer tanpa pesan menggantung.

### Uji ketahanan stack yang berjalan

[`scripts/resilience_homelab.py`](scripts/resilience_homelab.py) menguji deployment nyata (bukan fake) dari
host Proxmox: Docker di VM dikendalikan lewat `qm guest exec`, job dikirim ke NATS/gateway sungguhan.
**Destruktif** — me-restart worker, NATS, dan llama.cpp; monitoring akan mengirim alert down → pulih.

```bash
export RT_HOST=<docker-host-ip> RT_VMID=<proxmox-vmid> RT_LLAMA_CTR=<llama-container>
python scripts/resilience_homelab.py                       # semua skenario, ±10 menit
OUTAGE_SECONDS=90 python scripts/resilience_homelab.py outage
```

| Skenario | Yang dibuktikan |
|---|---|
| `dup` | duplikat `job_id` tanpa inference ulang; payload invalid & error permanen llama.cpp → DLQ tanpa retry |
| `conc` | 6 job bersamaan: inference aktif ≤ `LLM_MAX_CONCURRENCY`, pesan in-flight ≤ `max_ack_pending` |
| `graceful` | SIGTERM: job pendek diselesaikan dulu; job > `SHUTDOWN_TIMEOUT` dibatalkan & diulang tanpa menghitung attempt |
| `kill` | SIGKILL: redelivery setelah `ack_wait`, klaim ulang, hasil dipublish sekali |
| `outage` | llama.cpp mati `OUTAGE_SECONDS`: job ditunda (attempt tidak bertambah), selesai setelah pulih |
| `tokens` | `max_tokens` sangat kecil: tidak ada job `completed` berjawaban kosong; yang gagal masuk DLQ dengan pesan `max_tokens` |
| `persist` | restart NATS + worker: status/hasil di KV, file hasil, dan consumer tetap utuh |
| `mconc` | v2: 12 job ke dua instance, slot terpakai (KV) & inference aktif Σ instance ≤ kapasitas backend, kerja terbagi |
| `mdup` | v2: `job_id` sama dikirim 6× ke dua instance → tepat satu inference |
| `mslot` | v2: pemegang slot di-SIGKILL → job tetap selesai tanpa DLQ, tidak ada slot bocor |
| `moutage` | v2: dua instance + llama.cpp mati `MULTI_OUTAGE_SECONDS` (90) → semua job selesai, attempt tidak dihitung |

Skenario `m*` butuh instance kedua (`RT_WORKER_B=<container>`, `RT_METRICS_B_PORT`, `RT_BACKEND_ID`); tanpa
`RT_WORKER_B` skenario itu dilewati dan skenario lama menjumlahkan metric satu instance saja.

Target wajib diatur lewat env `RT_HOST`, `RT_VMID`, `RT_LLAMA_CTR` (opsional lainnya: lihat docstring
skrip). Hasil terakhir
(2026-12-03): 18/18 lulus + pemadaman llama.cpp 96 detik.

### CI

[`.github/workflows/ci.yml`](.github/workflows/ci.yml) berjalan pada push ke `main` dan setiap pull request:
`ruff`, unit test (Python 3.11–3.13), E2E dengan nats-server 2.12.7 (log diunggah sebagai artifact bila
gagal), serta build image Docker + smoke test (user non-root, exit code konfigurasi invalid / NATS tak
terjangkau).

## HTTP gateway (n8n)

Klien tanpa library NATS (mis. **n8n**) memakai gateway `python -m ai_worker.gateway` (service `gateway`,
port 8088). Gateway mem-publish ke `jobs.ai.process` (atau ke subject rute bila [tabel rute](#rute--jenis-job)
diisi) dan membaca status/hasil dari KV `AI_JOB_STATE`.

| Endpoint | Fungsi |
|---|---|
| `POST /v1/jobs[?wait=<detik>]` | Kirim job (schema sama dengan pesan NATS; `job_id` opsional, dibuat otomatis). `wait>0` → tunggu hasil: 200 bila selesai, 202 bila belum |
| `GET /v1/jobs/{job_id}[?wait=<detik>]` | Status + hasil (`queued` / `processing` / `retry_wait` / `completed` / `failed` / `cancelled`), 404 bila tidak dikenal |
| `DELETE /v1/jobs/{job_id}[?reason=..&wait=<detik>]` | Cancel job (butuh `CANCEL_ENABLED=true`, lihat di bawah): 200 `cancelled`, 202 masih dihentikan worker, 409 sudah selesai/gagal, 403 `cancel_disabled` |
| `GET /v1/routes` | Daftar rute (`kind`, subject, `backend_id`, task, `provider`, `data_class`) dan `default_kind`; `routing: false` bila tabel rute kosong |
| `GET /healthz` | Koneksi NATS (tanpa auth) |

- Auth: `Authorization: Bearer <key>` atau `X-API-Key: <key>`; key = `GATEWAY_API_KEY` atau key klien di
  `GATEWAY_CLIENTS_JSON`. Wajib diset bila port terbuka ke LAN. Kind cloud ditolak 403 untuk klien yang tidak
  diizinkan atau job tanpa `"data_class": "normal"`.
- Idempotent: POST dengan `job_id` yang sudah `completed` langsung mengembalikan hasil tersimpan, tanpa
  inference ulang. Di n8n pakai `job_id: 'n8n-' + $execution.id` agar retry node aman.
- `wait` dibatasi `GATEWAY_MAX_WAIT` (default 600 detik). Set timeout node HTTP Request sedikit di atas
  nilai `wait`.

**Cancel job** (V4, [ADR 0001](docs/adr/0001-control-plane.md) §5): sumber kebenaran = KV. Job yang menunggu
(`queued`/`retry_wait`, atau belum dikenal → tombstone) langsung `cancelled` dan di-ack worker tanpa diproses. Job
yang sedang diproses hanya diberi `cancel_requested`, lalu gateway mengirim sinyal `ai.control.cancel`; worker
pemilik menghentikan inference (segera lewat sinyal, paling lambat di renew lease berikutnya ±`NATS_ACK_WAIT`/4),
menulis `cancelled`, dan `term` **tanpa DLQ**. Job yang sudah `completed`/`failed` tidak bisa dibatalkan (409).
Pembatal dicatat di `cancel_requested.by` (nama klien gateway) dan di log.

| Variabel | Default | Keterangan |
|---|---|---|
| `CANCEL_ENABLED` | `false` | gateway menerima `DELETE`; worker mendengar sinyal. Aktifkan setelah SEMUA stack v3.8.0. agent-runner punya flag yang sama (v3.9.0, `DELETE /v1/runs/{id}`, lihat [deploy/agent-runner](deploy/agent-runner/README.md)) |
| `CANCEL_SLOT_GRACE` | `30` | detik menunggu backend berhenti sebelum slot dilepas (diabaikan bila `LLM_CANCEL_VERIFIED=true`) |
| `NATS_CANCEL_SUBJECT` | `ai.control.cancel` | subject sinyal (core NATS) |

**Community node n8n:** [integrations/n8n-nodes-ai-queue](integrations/n8n-nodes-ai-queue/README.md) menyediakan
node **AI Queue** (Run / Submit / Get) dan credential **AI Queue API**, termasuk penanganan long-poll, 503,
idempotensi `job_id`, dan dukungan sebagai tool AI Agent. Ini cara yang disarankan untuk n8n.

Tanpa community node: contoh workflow siap impor [examples/n8n-ai-job.json](examples/n8n-ai-job.json) (Manual Trigger →
HTTP Request `POST /v1/jobs?wait=300` → ambil `result.output`). Ganti `<gateway-host>` di URL node
HTTP Request dengan alamat host Docker. Buat credential **Header Auth** di n8n
(`Name: X-API-Key`, `Value: <GATEWAY_API_KEY>`) lalu pilih di node HTTP Request.

## Alert lewat Gatus

Alternatif Telegram langsung: set `GATUS_URL` + `GATUS_TOKEN`, worker push status ke *external endpoint*
Gatus (`GATUS_EXTERNAL_KEY`, default `vm-docker_ai-queue-worker-jobs`; boleh memakai `{worker_id}` untuk satu
endpoint per instance) setiap `GATUS_PUSH_INTERVAL` detik
dan segera saat status berubah (≥ `ALERT_FAILURE_THRESHOLD` kegagalan beruntun, pulih, publish DLQ gagal,
max-deliveries). Konfigurasi Gatus:

```yaml
external-endpoints:
  - name: ai-queue-worker jobs
    group: VM Docker
    token: "${GATUS_PUSH_TOKEN}"
    heartbeat:
      interval: 5m          # alert juga bila worker berhenti melapor
    alerts:
      - type: telegram
        failure-threshold: 1
        success-threshold: 1
        send-on-resolved: true
```

## Observability

- Log JSON ke stdout: `ts, level, logger, msg, service, worker_id, job_id, attempt, llm_attempt,
  delivery_count, stream_seq, duration_ms, error`.
- Prometheus di `:9108/metrics` (`METRICS_PORT=0` untuk menonaktifkan):
  `ai_worker_jobs_processed_total{status}`, `ai_worker_jobs_failed_total{reason}`,
  `ai_worker_llm_latency_seconds`, `ai_worker_queue_wait_seconds`, `ai_worker_active_jobs`,
  `ai_worker_llm_active_requests`, `ai_worker_llm_up`, `ai_worker_fenced_total{stage}`,
  `ai_worker_info{...}`, dan metric slot pool (lihat
  [Concurrency sadar-resource](#concurrency-sadar-resource-slot-pool)).
- Telegram: kegagalan beruntun ≥ `ALERT_FAILURE_THRESHOLD`, llama.cpp tidak merespons
  (`LLM_HEALTH_FAIL_THRESHOLD` health check berturut), publish DLQ gagal, max-deliveries advisory, serta
  pesan pemulihan. Cooldown per jenis alert (`ALERT_COOLDOWN_SECONDS`). Kegagalan kirim hanya di-log.
- Docker HEALTHCHECK: fetch loop menyentuh `/tmp/worker.alive`; unhealthy jika > 60 detik.

### Event job (V4, [ADR 0001](docs/adr/0001-control-plane.md) §2)

Dengan `EVENTS_ENABLED=true`, worker dan agent-runner menerbitkan event kecil ke `ai.events.job.<status>`
(`started`, `completed`, `failed`, `retry`, `escalated`) untuk pengamat (Supervisor, dashboard, orkestrator V5). Isinya
tanpa prompt/hasil: `event_id` (`<job_id>:<kind>:<status>:<attempt>`, juga `Nats-Msg-Id`), `job_id`, `status`,
`source`, `worker_id`, `attempt`, `ts`, dan bila ada `kind`, `backend_id`, `duration_ms`, `reason`, `model`,
`escalated_from`, `to_kind`.

- **Best-effort:** gagal terbit hanya di-log + `ai_events_publish_failed_total{status}`; job tidak terpengaruh.
  Sumber kebenaran status tetap KV `AI_JOB_STATE`. Job duplikat yang dijawab dari hasil lama tidak menerbitkan
  event lagi.
- Stream `AI_EVENTS` (`ai.events.>`, 7 hari / 1 GB, `discard=old`) dibuat admin:
  `NATS_USER=aiq-admin NATS_PASSWORD=... python scripts/ensure_events_stream.py --url nats://HOST:4222`
  (atau `EVENTS_CREATE_STREAM=true` di dev tanpa login). Tanpa stream, publish gagal dan hanya terhitung di metrik.
- ACL: `aiq-worker` dan `agent-runner` hanya boleh publish `ai.events.job.>`.
- Registry `AI_WORKERS` kini juga mencatat `routes`, `inflight_jobs` (maks. 20 `job_id`), dan `slots_held`.

| Variabel | Default | Keterangan |
|---|---|---|
| `EVENTS_ENABLED` | `false` | `true` = terbitkan event job (worker & agent-runner) |
| `EVENTS_CREATE_STREAM` | `false` | buat stream event saat start bila belum ada (butuh izin buat stream) |
| `EVENTS_STREAM` | `AI_EVENTS` | nama stream event |

## Supervisor armada (V4 Langkah 9-1)

`python -m ai_supervisor` (image yang sama; stack [deploy/portainer-supervisor.yml](deploy/portainer-supervisor.yml))
mengamati armada setiap `SUPERVISOR_INTERVAL` detik dan **tidak mengubah apa pun** milik worker. Satu instance
menjadi leader lewat lease KV `AI_SUPERVISOR` (ADR 0001 §1); instance lain menunggu.

| Dibaca | Dari |
|---|---|
| instance hidup & rute yang dilayani | KV `AI_WORKERS` (key didaftar lewat `STREAM.INFO` + filter subject, tanpa consumer) |
| antrean per rute (`num_pending`, `num_ack_pending`, `num_redelivered`) | daftar consumer stream `AI_JOBS` |
| jumlah DLQ | subject `jobs.ai.dlq` di stream `AI_JOBS` |
| slot GPU | KV `AI_LLM_SLOTS` |
| kuota cloud hari ini | KV `AI_CLOUD_QUOTA` |
| isi stream | `AI_EVENTS`, `AI_JOBS` |
| backend | `GET <url><health_path>` dari `BACKENDS_JSON` (hanya `/health` publik; tanpa API key) |

Aturan alert (satu Gatus external endpoint `vm-docker_ai-supervisor`: `success=false` + daftar alert):

| Aturan | Menyala bila |
|---|---|
| `route_no_instance` | rute di `ROUTES_JSON` tanpa worker hidup |
| `backlog` | `num_pending` consumer > `BACKLOG_THRESHOLD` selama ≥ `BACKLOG_MINUTES` |
| `dlq_growth` | DLQ bertambah (alert bertahan `DLQ_ALERT_MINUTES`) |
| `orphan_slot` | slot masih ber-lease tapi pemegangnya tidak ada di registry selama ≥ `ORPHAN_SLOT_SECONDS` |
| `backend_down` | `/health` gagal `BACKEND_FAIL_THRESHOLD`× berturut-turut |
| `stream_fill` | stream ≥ `STREAM_FILL_RATIO` dari batasnya (event lama akan dibuang) |
| `cloud_quota` | kuota cloud hari ini ≥ `QUOTA_ALERT_RATIO` |
| `source_error` | salah satu sumber di atas gagal dibaca (bukan dianggap nol) |

- `GET /v1/fleet` (Bearer `SUPERVISOR_API_KEY`, wajib diisi atau service menolak start) memuat semua data di atas
  + alert aktif; `GET /healthz` tanpa auth. Metrics `ai_supervisor_*` di `METRICS_PORT` (9120).
- `WRITE_BACKENDS=true`: status backend ditulis ke KV `AI_BACKENDS` (`{up, since, checked_at, detail}` per
  `backend_id`), untuk eskalasi saat lokal mati (rencana 13.6). Default mati.
- User NATS `aiq-supervisor` (`NATS_SUPERVISOR_PASSWORD`): baca-saja, ditambah tulis bucket `AI_SUPERVISOR` /
  `AI_BACKENDS`. Kata sandi kosong di stack NATS → diisi acak saat start (user ada tapi tak terpakai).
- **Replay DLQ (9-2):** `POST /v1/dlq/replay` (Bearer) dengan body
  `{"dry_run": true, "job_ids": [...], "reason": "...", "limit": 20, "by": "nama", "again": false}` (semua opsional).
  - `dry_run` default `true`: hanya menampilkan kandidat + `new_job_id`. Replay nyata butuh
    `SUPERVISOR_ACTIONS_ENABLED=true`.
  - Job dikirim ulang ke subject aslinya dengan **job_id baru** `rp-<n>-<id asli>` (≤128 karakter) dan
    `metadata.replay_of` / `replay_n` / `replay_dlq_seq` / `replayed_by`. Id lama tidak bisa dipakai lagi karena
    worker meng-ack job yang status KV-nya `FAILED`. `n` dicadangkan di KV `AI_SUPERVISOR` (`replay.<id>`).
  - Dilewati (dengan alasan di `skip`): pesan DLQ rusak, payload bukan job / tidak valid, subject bukan rute,
    job yang sama dua kali dalam satu permintaan, dan job yang **sudah pernah di-replay** (`sudah_direplay`; pesan
    DLQ aslinya tetap ada) kecuali `"again": true`. Setiap replay dicatat di log (`by`, id lama/baru).
  - Lepas slot manual sengaja tidak ada: worker sudah mengambil alih slot yang lease-nya habis.

## Struktur

```
src/ai_worker/
  config.py      Settings (pydantic-settings) + validasi lintas-field
  models.py      JobRequest (schema 1/2) / JobResult / JobState / DeadLetter
  routes.py      tabel rute V3 (kind → subject + backend_id)
  processor.py   siklus hidup satu pesan (ack/nak/term)
  worker.py      koneksi NATS, stream/consumer/KV, fetch loop, shutdown
  llm_client.py  klien llama.cpp + retry
  state.py       JobStateStore (JetStream KV, CAS)
  registry.py    registry instance (KV AI_WORKERS)
  slots.py       slot pool backend lintas instance (KV AI_LLM_SLOTS)
  quota.py       kuota harian rute cloud (KV AI_CLOUD_QUOTA, reservasi CAS)
  sinks.py       FileSink (atomik) / NatsSink (PubAck)
  dlq.py         DeadLetterPublisher
  alerter.py     TelegramAlerter
  heartbeat.py   in_progress() berkala
  metrics.py     Prometheus
  log.py         JSON logging + konteks per task
  natsauth.py    opsi login NATS (dipakai juga agent-runner)
src/ai_supervisor/  Supervisor armada (config, sources, rules, service, http, metrics)
```

## Roadmap

| Versi | Status | Isi |
|---|---|---|
| **V1** (`v1.0.0`) | ✅ selesai | Satu worker per jalur, idempotensi KV, retry/DLQ, gateway HTTP, node n8n. |
| **V2** (`v2.0.0`) | ✅ selesai | Beberapa instance per jalur: pagar status job (CAS + renew lease), registry instance, [slot pool](#concurrency-sadar-resource-slot-pool) terdistribusi dengan handoff antar-instance. |
| **V3** (`v3.0.0`–`v3.6.1`) | ✅ selesai | [Routing per jenis job](#rute--jenis-job): schema v2 (`kind`/`task`/`input`), tabel rute di gateway, rute `general` / `heavy` / `analysis` / `embedding`; task embedding dengan hasil besar sink-dulu; node n8n 0.2.0 (Job Kind + Embedding); login NATS per service (`v3.1.0`); stack satu-rute di backend sendiri (`v3.2.0`); kebijakan data cloud + schema 3 + klien gateway (`v3.3.0`); `LLM_STREAM` untuk proxy cloud (`v3.4.0`); job yang ditolak sebelum klaim jadi `failed` di KV (`v3.4.1`); kebijakan rute eskalasi + kuota harian cloud (`v3.5.0`); hand-off eskalasi lokal → cloud (`v3.6.0`); hand-off tanpa model lokal (`v3.6.1`). |
| **V4** | ✅ selesai (8a lease + event job v3.7; 8b cancel job v3.8 worker / v3.9 agent-runner; 9-1 Supervisor read-only v3.10; 9-2 replay DLQ v3.11; [ADR 0001](docs/adr/0001-control-plane.md)) | Event job + helper lease bersama (`ai_common.lease`) → cancel job → **Supervisor** (alert armada: rute tanpa worker, backlog, DLQ, slot tertahan; replay DLQ dengan job_id baru). **Scheduler dipindah ke V5** (`ai-orchestrator`); sampai itu ada, jadwal tetap di n8n. |
| **V5** | 📐 dirancang, **repo terpisah** | Orkestrator alur multi-langkah (mis. Architect → Builder → QA → Security → review manusia) sebagai **service dan repo sendiri** ([`aigabutbut/ai-orchestrator`](https://github.com/aigabutbut/ai-orchestrator)), bukan bagian repo ini. **Scheduler** (cron idempotent + kuota, dulu rencana V4) juga masuk ke sana. Repo ini menyediakan kontraknya: subject NATS + JSON job/hasil/DLQ, [event job, cancel, lease (ADR 0001)](docs/adr/0001-control-plane.md), dan user NATS di `docker-compose.nats.yml`. Pelaksana pluggable (worker, agent-runner, n8n, harness agen lain); **berdampingan dengan n8n, tidak menggantikannya**; hanya pola orkestrasi yang sudah teruji (Temporal, Step Functions, Conductor, transactional outbox). |

Riwayat rilis:
- `v3.4.0`: `LLM_STREAM` (chat backend lewat SSE, digabung di worker). Wajib untuk combo 9router 0.5.128.
- `v3.4.1`: perbaikan: job `invalid_job` / `wrong_route` / `policy_violation` tidak lagi tertahan `queued` di KV (PR #19).
- `v3.5.0`: tabel rute dengan `escalate` / `cloud_quota` + field eskalasi di job/hasil (PR #21, node n8n 0.3.1); kuota harian panggilan cloud dengan reservasi CAS, DLQ `cloud_quota_exhausted`, `quota_today` di `GET /v1/routes`, ACL KV `AI_CLOUD_QUOTA` (PR #22).
- `v3.6.0`: hand-off eskalasi worker lokal → rute cloud saat `after_s` lewat atau token habis (`length`), POST ulang ke rute cloud, ACL `aiq-worker` publish `jobs.ai.cloud.>`, validasi `escalate` untuk rute lewat `NATS_SUBJECT` (PR #24).
- `v3.6.1`: salinan job hasil hand-off (worker maupun POST ulang di gateway) tidak membawa `model` lokal — backend cloud menolak nama model yang tidak dikenalnya (9router HTTP 403); rute cloud memakai modelnya sendiri.
  Default `false`, sehingga perilakunya sama dengan `v3.3.0`.
- `v3.3.0`: persiapan rute cloud. `LLM_HEALTH_PATH` / `LLM_503_IS_LOADING` untuk backend proxy, field rute
  `provider` / `data_class`, job schema 3 (`data_class`, `source_client`), `GATEWAY_CLIENTS_JSON` (kind cloud harus
  diizinkan per klien), dan node n8n 0.3.0 (Data Class). Tanpa env baru, perilakunya sama dengan `v3.2.0`.
- `v3.2.0`: `deploy/portainer-route.yml` (satu worker per rute dengan backend, slot, dan kunci sendiri), sehingga
  rute embedding bisa berjalan di server embedding terpisah. Versi paket kini sesuai tag. Sebelumnya `v3.x`
  melaporkan `2.0.0` di metrics dan registry.
- `v3.1.0`: login NATS per service (`NATS_AUTH_MODE=auth`).
- `v3.0.0`: routing per jenis job, task embedding, node n8n 0.2.0.
- `v2.0.0`: multi-instance + slot pool.

## Lisensi

[Apache License 2.0](LICENSE). Lihat juga [NOTICE](NOTICE).
