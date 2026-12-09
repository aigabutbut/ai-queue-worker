# Deploy agent-runner (VM sandbox)

Runner menjalankan resep `check` / `test` / `audit` untuk repo yang ada di `REPOS`, masing-masing dalam
container sekali pakai (non-root, tanpa capability, batas CPU/RAM/PID, Postgres tmpfs, jaringan per job).
Kontrak pesan: lihat docstring `src/agent_runner/processor.py`.

1. Siapkan folder di VM sandbox, mis. `/opt/agent-runner`, berisi `docker-compose.yml` dan `.env` dari contoh ini.
2. Deploy key **read-only** untuk tiap repo privat:
   `ssh-keygen -t ed25519 -N '' -C agent-runner -f deploy_key` lalu daftarkan `deploy_key.pub` di
   GitHub → repo → Settings → Deploy keys (tanpa write access).
3. `ssh-keyscan github.com > known_hosts` lalu cocokkan sidik jarinya dengan yang dipublikasikan GitHub.
4. `mkdir -p /var/lib/agent-runner/work && docker compose up -d`.

Kirim job lewat NATS (subject `jobs.agent.run`) atau lewat HTTP gateway (port 8089, header `X-API-Key`):
`POST /v1/runs?wait=900` dengan body yang sama, lalu `GET /v1/runs/{job_id}?wait=` untuk status/hasil.
Body job:
```json
{"job_id": "coffeetip-main-1", "repo": "aigabutbut/coffeetip", "ref": "main", "task": "test"}
```
Hasil di `jobs.agent.completed` dan KV `AGENT_JOB_STATE`: `passed`, `summary`, `commit`, dan tiap langkah
(exit code, durasi, ekor log). Test merah = hasil sah (`passed: false`); hanya kegagalan lingkungan yang diulang
lalu masuk `jobs.agent.dlq`.

**Cancel run** (V4 8b-2, `CANCEL_ENABLED=true` di runner **dan** gateway, default `false`):
`DELETE /v1/runs/{job_id}?reason=<alasan>&wait=30`.

| Status run | Hasil `DELETE` |
|---|---|
| belum ada / `queued` / `retry_wait` | langsung `cancelled` (200); pesan yang datang kemudian di-ack tanpa dijalankan |
| `running` | 202 + `cancel_requested`, sinyal `ai.control.cancel`: runner menghapus container sandbox, menulis `cancelled`, `term` tanpa DLQ |
| `completed` / `failed` | 409 |

Bila sinyal hilang, runner menemukan permintaan itu lewat cek KV tiap `CANCEL_POLL_INTERVAL` (default
`NATS_ACK_WAIT`/4) atau saat menulis hasil (CAS). Shutdown tetap mengembalikan job ke antrean seperti biasa.
Butuh izin NATS dari `docker-compose.nats.yml` v3.9.0 (`agent-gateway` publish / `agent-runner` subscribe
`ai.control.cancel`).

Keamanan: runner memegang socket Docker VM ini, jadi VM ini harus diperlakukan sebagai sandbox — tanpa
secret produksi dan tanpa layanan penting lain.
