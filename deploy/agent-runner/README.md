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

Keamanan: runner memegang socket Docker VM ini, jadi VM ini harus diperlakukan sebagai sandbox — tanpa
secret produksi dan tanpa layanan penting lain.
