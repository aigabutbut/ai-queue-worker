# ADR 0001 — Control plane V4: lease, event job, cancel, registry, retensi, auth HTTP

- **Status:** diterima (Langkah 8a). Bagian cancel = kontrak untuk Langkah 8b; auth HTTP = kontrak untuk Langkah 9/10.
- **Tanggal:** 2026-12-10
- **Rencana:** `plans/ai-queue-worker-v2-v4.md` (V4), `plans/ai-queue-worker-langkah13-hybrid-r4.md` §9.

## Konteks

V2–V3 membuat worker antrean yang aman dijalankan banyak instance (lease + pagar CAS job, registry, slot pool,
rute, kebijakan data, kuota cloud, hand-off eskalasi). V4 menambah service di luar worker (Supervisor,
Scheduler) dan V5 nanti lapisan orkestrasi terpisah (ALC) yang **berdampingan dengan n8n, bukan menggantikannya**.
Service-service itu butuh tiga hal dari worker: cara bersama memegang lease, aliran event job yang bisa diamati,
dan cara membatalkan job.

**Prinsip (keputusan pemilik):** pakai pola yang sudah ada dan teruji di sistem matang; jangan bereksperimen.
Setiap keputusan di bawah menyebut rujukannya. Pola tanpa rujukan tidak dipakai.

## Keputusan

### 1. Lease bersama: `ai_common.lease.KvLease`

- **Rujukan:** Kubernetes `coordination.k8s.io/Lease` + client-go `leaderelection` (pemegang + batas waktu, tulis
  dengan `resourceVersion`, kandidat menunggu satu periode lalu mengambil alih hanya bila catatan tidak berubah);
  etcd/Consul lock (hanya pemegang revisi terakhir yang boleh renew/release).
- Operasi: `acquire(settle=None)` (create → kalau ada: hidup → konflik atau tunggu `settle` sekali; kedaluwarsa /
  tak terbaca → `update(last=rev)`), `renew()` (`update(last=rev)`; gagal → `lost`, tidak menulis lagi),
  `release()` (`delete(last=rev)`; sudah diambil alih/hilang = diam).
- Nilai lease ditentukan pemanggil (`make_value(lease_until)`, `read_expiry(raw)`), helper tidak tahu skemanya.
- **Dipakai:** registry instance `AI_WORKERS` (refactor 8a, perilaku sama; tes registry lama lulus tanpa diubah),
  lalu Supervisor (leader tunggal), Scheduler (leader `AI_SCHEDULER_LEADER`), ALC.
- **Sengaja TIDAK dipakai** (beda dengan rencana awal yang menyebut "refactor semua"):
  - *Pagar status job* (`ai_worker.processor` + `state.py`): yang dipagari adalah status job (`queued → processing
    → completed/failed`, hand-off, nanti `cancelled`), bukan sekadar kepemilikan. Lease job hanyalah satu field di
    `JobState`; memaksanya ke helper generik menambah risiko di jalur produksi tanpa manfaat bagi V4.
  - *Slot GPU* (`ai_worker.slots`): nilai `{}` = slot kosong (tidak pernah delete), petunjuk antre `.want`, dan
    banyak key per backend. Sama: semantik khusus, sudah teruji di produksi.
  Keduanya tetap memakai pola yang sama (CAS `last=rev`, nonce pemegang); helper hanya untuk lease "satu key, satu
  pemegang".

### 2. Event job: `ai.events.job.<status>`

- **Rujukan:** CloudEvents (envelope kecil: id/type/time/subject, data minimal), Temporal/Argo event history
  (riwayat transisi yang bisa diputar ulang), transactional outbox (status ditulis dulu, event menyusul).
- Status: `started`, `completed`, `failed`, `retry`, `escalated` (hand-off ke rute cloud, Langkah 13.4).
- Payload kecil, tanpa isi prompt/hasil:
  `{event_id, job_id, status, kind, worker_id, backend_id, attempt, ts, duration_ms?, reason?, model?,
  escalated_from?, to_kind?}`. `event_id` deterministik `<job_id>:<kind>:<status>:<attempt>` sehingga konsumen
  bisa dedup (header `Nats-Msg-Id` sama). `kind` wajib ikut karena attempt mulai ulang di rute cloud setelah hand-off
  (v3.7.0 tanpa `kind`: `started` cloud dibuang sebagai duplikat; diperbaiki v3.7.1).
- Stream baru `AI_EVENTS` (`ai.events.>`): `max_age` 7 hari, `max_bytes` 1 GB, `discard=old` (event tertua hilang
  diam-diam saat penuh → Supervisor memberi alert di 80 %). Dibuat oleh skrip, atau saat start bila
  `EVENTS_CREATE_STREAM=true`.
- **Best-effort:** gagal publish event tidak boleh menggagalkan atau menunda ack job; cukup log + metrik.
  Event BUKAN sumber kebenaran: sumber kebenaran tetap KV `AI_JOB_STATE`. Konsumen yang butuh kepastian membaca KV.
- Default `EVENTS_ENABLED=false` (tanpa fitur = perilaku V3 persis).
- Job duplikat yang dijawab dari hasil lama (`_replay_completed`) **tidak** menerbitkan `completed` lagi.
- `ai_worker` dan `agent_runner` sama-sama menerbitkan event.
- **ACL NATS (aturan D11):** user `aiq-worker` dan `agent-runner` mendapat izin publish `ai.events.job.>` (+
  `STREAM.INFO.AI_EVENTS`) saja, tidak membuat stream; stream dibuat admin (`scripts/ensure_events_stream.py`).
  Pembaca event (Supervisor/ALC) nanti memakai user sendiri dengan izin consumer `AI_EVENTS`.

### 3. Registry `AI_WORKERS`

- Catatan instance ditambah `routes` (kind yang dilayani), `inflight_jobs` (daftar job_id, dibatasi), `slots_held`
  (jumlah slot GPU yang sedang dipegang). Field baru opsional: pembaca lama mengabaikannya.
- Registry tetap hanya untuk keunikan `WORKER_ID` dan observabilitas; takeover job tetap diputuskan pagar CAS job.

### 4. Retensi

| Data | Batas |
|---|---|
| Stream `AI_JOBS` (job + `jobs.ai.completed`) | seperti sekarang |
| DLQ `jobs.ai.dlq`, `jobs.agent.dlq` | target 30 hari — **ditunda** (lihat di bawah) |
| KV `AI_JOB_STATE` | TTL 7 hari (sudah ada) |
| KV `AI_WORKERS` | TTL 1 hari |
| Stream `AI_EVENTS` | 7 hari / 1 GB, `discard=old` |

DLQ tinggal di stream `AI_JOBS` bersama job, dan JetStream tidak punya `max_age` per subject. Batas 30 hari
butuh TTL per pesan (header `Nats-TTL`, NATS ≥ 2.11, ADR-43 NATS) yang mewajibkan `allow_msg_ttl` di stream
`AI_JOBS` — perubahan stream produksi yang tidak bisa dibatalkan. Publish dengan `Nats-TTL` ke stream tanpa
opsi itu ditolak server, sehingga DLQ bisa gagal terbit. Karena itu retensi DLQ dikerjakan terpisah sebagai
langkah operasional berizin (aktifkan `allow_msg_ttl` dulu, baru worker mengirim `Nats-TTL`). Saat ini
`AI_JOBS` ±10 MB / 1,5 rb pesan, jadi belum mendesak. KV `AI_WORKERS` sudah ber-TTL 1 hari sejak V2.

### 5. Cancel (kontrak untuk Langkah 8b)

- **Rujukan:** Kubernetes graceful termination / Temporal `RequestCancelWorkflowExecution` (permintaan cancel
  dicatat di state yang tahan banting dulu; sinyal hanya mempercepat), pola "cancellation token".
- Sumber kebenaran = KV: pembatal menulis `cancel_requested` ke `JobState` dengan CAS **lebih dulu**, lalu publish
  `ai.control.cancel {job_id, reason}` (core NATS, boleh hilang). Worker memeriksa ulang di setiap renew lease job.
- `JobStatus.CANCELLED` baru; **rollout pembaca dulu** (semua worker/gateway bisa membaca `cancelled` sebelum ada
  penulisnya).
- Cancel in-flight: tulis `CANCELLED` dengan CAS lalu `term` tanpa nak. **Pengecualian disengaja** dari "DLQ sebelum
  term": job yang dibatalkan tidak masuk DLQ.
- Slot GPU dilepas setelah backend terbukti berhenti (`GET /slots` tidak memproses request itu) atau
  `CANCEL_SLOT_GRACE` (30 dtk). Backend cloud (9router): cancel = tutup HTTP; bila upstream tidak berhenti, kuota
  tetap terpakai (dicatat, diterima).
- Job yang sudah di-hand-off: status KV menentukan; worker cloud yang memegang lease yang membatalkan.
- Cancel job `completed`/`failed` = no-op (`DELETE /v1/jobs/{id}` → 409).

**Implementasi 8b-1 (v3.8.0, ai-queue-worker):**
- `ai_worker.cancel.request_cancel` (dipakai gateway, nanti Supervisor/ALC): key belum ada → tombstone `cancelled`;
  `queued`/`retry_wait`/`processing` dengan lease kedaluwarsa → langsung `cancelled`; `processing` hidup → hanya
  isi `cancel_requested` (permintaan pertama berlaku) + sinyal; selain itu `conflict`. Setiap tulis CAS, baca ulang
  bila kalah (maks. 5×).
- Worker: konflik CAS di renew/commit/hand-off dibaca ulang; bila KV berisi `cancel_requested` untuk klaim ini
  (worker & attempt sama) atau sudah `cancelled`, revisi diadopsi dan job dihentikan (bukan "dipagari").
  Inference berjalan di task terpisah sehingga cancel atas permintaan (task itu saja) dibedakan dari shutdown
  (`Task.cancelling()` pada handle) — shutdown tetap `nak` seperti v1.
- Rollout "pembaca dulu" lewat flag: semua image v3.8.0 membaca `cancelled`/`cancel_requested`; penulis (gateway
  `DELETE`) dan pendengar sinyal baru aktif dengan `CANCEL_ENABLED=true` setelah semua stack ter-update.
- Slot: dilepas segera bila `LLM_CANCEL_VERIFIED=true` (backend terbukti berhenti saat klien putus); selain itu
  tunggu `GET /slots` tanpa slot `is_processing` atau `CANCEL_SLOT_GRACE`. Catatan: `/slots` tidak bisa memetakan
  request ke slot, jadi pada backend yang ramai worker menunggu grace penuh (aman, sedikit boros kapasitas).
- Event `cancelled`. Hasil yang dikirim ke sink sebelum cancel menang (hasil besar, sink lebih dulu dari KV) bisa
  tetap terbit di `jobs.ai.completed` walau status akhirnya `cancelled` (at-least-once, diterima).
- agent-runner menyusul di 8b-2.

**Implementasi 8b-2 (v3.9.0, agent-runner):** aturan pembatal sama (`agent_runner.cancel.request_run_cancel`,
status `running` menggantikan `processing`). Runner tidak memperpanjang lease job, jadi deteksi di luar sinyal
memakai cek KV berkala (`CANCEL_POLL_INTERVAL`, default `NATS_ACK_WAIT`/4) dan CAS saat menulis hasil/`retry_wait`
(sebelumnya tulis biasa). Membatalkan task job menjalankan `docker rm -f` container langkah + cleanup jaringan &
Postgres sandbox (sudah ada untuk timeout/shutdown). Subject sinyal dipakai bersama worker; masing-masing hanya
bertindak bila KV-nya sendiri meminta. Shutdown yang terjadi setelah cancel diminta menulis `cancelled` (bukan
`retry_wait`) agar job tidak dihidupkan lagi.

### 6. Auth HTTP service V4 (kontrak untuk Langkah 9/10)

- **Rujukan:** RFC 6750 (Bearer token), OWASP (perbandingan secret constant-time, log audit untuk aksi tulis).
- Header `Authorization: Bearer <key>`, key per service (file secret / env), dibandingkan dengan
  `hmac.compare_digest`. Endpoint baca boleh tanpa key hanya bila dinyatakan eksplisit.
- Setiap aksi tulis dicatat (klien, aksi, target, waktu) di log terstruktur.
- Service yang punya endpoint tulis **menolak start** bila key tidak diisi.
- Diimplementasikan bersama service pertama yang membutuhkannya (Supervisor, Langkah 9), bukan di 8a.
- **9-1 (v3.10.0):** Supervisor `GET /v1/fleet` = Bearer `SUPERVISOR_API_KEY` (`hmac.compare_digest`), service
  menolak start tanpa key (walau 9-1 belum punya endpoint tulis, `/v1/fleet` memuat `job_id`). `/healthz` dan
  metrics sengaja tanpa auth. Leader tunggal memakai `KvLease` (bucket `AI_SUPERVISOR`, TTL 3× interval).
  Supervisor membaca daftar key KV lewat `STREAM.INFO` + filter subject (bukan `kv.keys()`), sehingga user NATS-nya
  tidak perlu izin membuat consumer di bucket milik worker.
- **9-2 (v3.11.0):** satu aksi tulis, `POST /v1/dlq/replay` (dry-run default, `SUPERVISOR_ACTIONS_ENABLED`
  default mati, audit di log). Event `ai.events.supervisor.*` dan lepas slot manual tidak dibuat (belum ada
  pembaca event; worker sudah mengambil alih slot kedaluwarsa).

### 7. Backend cloud dan batas sistem (dari rencana hybrid r4)

- 9router adalah satu backend cloud di belakang rute `cloud-analysis`; worker cloud hanya bicara ke 9router.
- **D2:** model lokal tidak pernah ada di combo 9router; pilihan lokal ↔ cloud hanya di antrean (tabel rute +
  eskalasi). Salinan hand-off tidak membawa `model` lokal (v3.6.1).
- **D3:** semua automation lewat antrean; tidak ada n8n/agent yang memanggil 9router langsung, supaya job terlihat
  oleh event (8a), cancel (8b), Supervisor (9), dan ALC (V5).

## Konsekuensi

- 8a dipecah dua PR: (1) helper lease + refactor registry + ADR ini, tanpa perubahan perilaku; (2) event job,
  stream `AI_EVENTS`, field registry, ACL, retensi.
- Service V4/V5 tidak menulis ulang logika lease; mereka memakai `KvLease`.
- Event bersifat at-most-once dari sisi publish (best-effort) dan at-least-once dari sisi konsumsi JetStream;
  konsumen wajib idempoten (dedup `event_id`) dan memakai KV untuk keputusan yang harus benar.
