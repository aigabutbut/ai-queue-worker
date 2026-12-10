/**
 * Klien gateway ai-queue-worker tanpa ketergantungan ke n8n, agar logika tunggu/ulang bisa diuji sendiri.
 *
 * Kontrak gateway:
 *   POST /v1/jobs?wait=N        → 200 (completed/failed) | 202 (belum selesai) | 400 | 401 | 503 (+Retry-After)
 *   GET  /v1/jobs/{id}?wait=N   → 200 | 202 | 404 (job tidak dikenal) | 401 | 503
 *   GET  /v1/routes             → {routing, default_kind, routes: [{kind, subject, backend_id, task}]} (V3)
 * POST ulang dengan job_id yang sama aman: job yang sudah ada tidak diproses dua kali.
 */

export type JobStatus = 'queued' | 'processing' | 'retry_wait' | 'completed' | 'failed' | 'unknown';

export interface JobResult {
	job_id: string;
	output: string;
	model?: string;
	finish_reason?: string;
	usage?: Record<string, unknown> | null;
	attempt?: number;
	llm_attempts?: number;
	duration_ms?: number;
	worker_id?: string;
	metadata?: Record<string, unknown>;
	output_type?: 'text' | 'embedding';
	embedding?: number[][] | null;
	dim?: number | null;
	[key: string]: unknown;
}

export interface JobView {
	job_id: string;
	status: JobStatus | string;
	attempts?: number;
	error?: string | null;
	result?: JobResult | null;
	[key: string]: unknown;
}

export interface GatewayResponse {
	statusCode: number;
	body: unknown;
	headers?: Record<string, unknown>;
}

export interface GatewayRequest {
	method: 'GET' | 'POST';
	path: string;
	qs?: Record<string, string | number>;
	body?: Record<string, unknown>;
	timeoutMs: number;
}

export type Requester = (request: GatewayRequest) => Promise<GatewayResponse>;
export type Sleeper = (ms: number) => Promise<void>;

export const TERMINAL_STATUSES = ['completed', 'failed'];
export const JOB_ID_PATTERN = /^[A-Za-z0-9][A-Za-z0-9_-]{0,127}$/;
/** Sama dengan KIND_PATTERN worker (routes.py). */
export const KIND_PATTERN = /^[a-z][a-z0-9-]{1,31}$/;
/** Batas bawaan worker (EMBED_MAX_INPUTS); gateway tetap memeriksa batas yang dikonfigurasi. */
export const EMBED_MAX_INPUTS = 256;

/** Satu permintaan long-poll ke gateway paling lama sekian detik (aman untuk proxy/timeout HTTP). */
export const DEFAULT_POLL_SECONDS = 60;
/** Berapa lama 503 (NATS restart / redeploy) ditoleransi, minimal, sebelum menyerah. */
export const MIN_UNAVAILABLE_SECONDS = 30;

export class GatewayError extends Error {
	constructor(
		message: string,
		readonly statusCode?: number,
		readonly body?: unknown,
	) {
		super(message);
		this.name = 'GatewayError';
	}
}

/** Isian node tidak valid (daftar teks, kind). Pesan tampil apa adanya di UI n8n. */
export class InvalidInputError extends Error {
	constructor(message: string) {
		super(message);
		this.name = 'InvalidInputError';
	}
}

export interface WaitOptions {
	/** Total waktu menunggu hasil (detik). 0 = kirim saja, jangan tunggu. */
	waitSeconds: number;
	pollSeconds?: number;
	now?: () => number;
}

export function isTerminal(view: JobView): boolean {
	return TERMINAL_STATUSES.includes(String(view.status));
}

export function generateJobId(prefix = 'n8n'): string {
	const time = Date.now().toString(36);
	const random = Math.random().toString(36).slice(2, 10).padEnd(8, '0');
	return `${prefix}-${time}-${random}`;
}

function errorText(body: unknown): string {
	if (body && typeof body === 'object' && 'error' in body) {
		return String((body as { error: unknown }).error);
	}
	return typeof body === 'string' ? body : JSON.stringify(body);
}

function retryAfterMs(headers: Record<string, unknown> | undefined): number {
	const raw = headers?.['retry-after'] ?? headers?.['Retry-After'];
	const seconds = Number(Array.isArray(raw) ? raw[0] : raw);
	return Number.isFinite(seconds) && seconds > 0 ? Math.min(seconds, 60) * 1000 : 5000;
}

function asView(body: unknown, statusCode: number): JobView {
	if (!body || typeof body !== 'object' || !('status' in body)) {
		throw new GatewayError(`Gateway mengembalikan respons yang tidak dikenal (HTTP ${statusCode})`, statusCode, body);
	}
	return body as JobView;
}

// Gateway sedang restart/redeploy: koneksi ditolak/putus sebelum ada respons HTTP. Pesan n8n untuk kode ini
// sudah dimanusiakan ("The service refused the connection - perhaps it is offline"), jadi cocokkan keduanya.
const UNREACHABLE_CODES = /^(ECONNREFUSED|ECONNRESET|EPIPE|ETIMEDOUT|ECONNABORTED|EHOSTUNREACH|ENETUNREACH|EAI_AGAIN)$/;
const UNREACHABLE_TEXT = /refused the connection|perhaps (it|the server) is offline|closed unexpectedly|socket hang up|ECONNREFUSED|ECONNRESET/i;

/** Error tanpa respons HTTP karena gateway tidak terjangkau (bukan salah isian/kredensial). */
export function isUnreachable(err: unknown): boolean {
	for (let e = err as { code?: unknown; message?: unknown; cause?: unknown } | undefined, depth = 0; e && depth < 5; depth++) {
		if (UNREACHABLE_CODES.test(String(e.code ?? '')) || UNREACHABLE_TEXT.test(String(e.message ?? ''))) return true;
		e = e.cause as typeof e;
	}
	return false;
}

/**
 * Kirim job (bila `job` diberikan) atau ikuti job yang sudah ada (`jobId`), lalu tunggu sampai selesai
 * atau `waitSeconds` habis. Mengembalikan status terakhir; pemanggil memutuskan apa arti status non-terminal.
 */
export async function waitForJob(
	request: Requester,
	sleep: Sleeper,
	target: { job: Record<string, unknown> & { job_id: string } } | { jobId: string },
	options: WaitOptions,
): Promise<JobView> {
	const now = options.now ?? Date.now;
	const pollSeconds = options.pollSeconds ?? DEFAULT_POLL_SECONDS;
	const start = now();
	const deadline = start + options.waitSeconds * 1000;
	const unavailableDeadline = start + Math.max(options.waitSeconds, MIN_UNAVAILABLE_SECONDS) * 1000;
	const jobId = 'job' in target ? target.job.job_id : target.jobId;
	let submitted = !('job' in target);

	for (;;) {
		const remaining = Math.max(0, Math.ceil((deadline - now()) / 1000));
		const wait = Math.min(pollSeconds, remaining);
		const timeoutMs = (wait + 30) * 1000;
		// Gateway restart = sama dengan 503: ulang dengan job_id sama (idempoten), batas waktu sama.
		const unavailable = (err: unknown): Promise<GatewayResponse> =>
			isUnreachable(err)
				? Promise.resolve({ statusCode: 503, body: { error: String((err as Error)?.message ?? err) }, headers: {} })
				: Promise.reject(err);
		const response = await (submitted
			? request({ method: 'GET', path: `/v1/jobs/${encodeURIComponent(jobId)}`, qs: { wait }, timeoutMs })
			: request({
					method: 'POST',
					path: '/v1/jobs',
					qs: { wait },
					body: (target as { job: Record<string, unknown> }).job,
					timeoutMs,
				})
		).catch(unavailable);

		switch (response.statusCode) {
			case 200:
				return asView(response.body, 200);
			case 202: {
				submitted = true;
				const view = asView(response.body, 202);
				if (now() >= deadline) return view;
				continue;
			}
			case 503: {
				// NATS restart / redeploy gateway: aman diulang dengan job_id yang sama.
				const delay = retryAfterMs(response.headers);
				if (now() + delay > unavailableDeadline) {
					throw new GatewayError(
						`Gateway ai-queue sementara tidak tersedia: ${errorText(response.body)}`,
						503,
						response.body,
					);
				}
				await sleep(delay);
				continue;
			}
			case 401:
				throw new GatewayError('API key ditolak gateway ai-queue (HTTP 401); periksa credential', 401, response.body);
			case 404:
				throw new GatewayError(`Job '${jobId}' tidak dikenal gateway (HTTP 404)`, 404, response.body);
			default:
				throw new GatewayError(
					`Gateway ai-queue menolak permintaan (HTTP ${response.statusCode}): ${errorText(response.body)}`,
					response.statusCode,
					response.body,
				);
		}
	}
}

/**
 * Daftar teks untuk embedding dari isian node: array JSON berisi string, atau satu teks per baris.
 * Baris kosong dibuang. Melempar Error berbahasa Inggris (tampil di UI n8n) bila hasilnya tidak valid.
 */
export function parseTexts(raw: unknown): string[] {
	let texts: unknown[];
	if (Array.isArray(raw)) {
		texts = raw;
	} else {
		const value = String(raw ?? '');
		if (value.trim().startsWith('[')) {
			let parsed: unknown = undefined;
			try {
				parsed = JSON.parse(value);
			} catch {
				parsed = undefined;
			}
			if (parsed === undefined) throw new InvalidInputError('Texts look like a JSON array but could not be parsed');
			if (!Array.isArray(parsed)) throw new InvalidInputError('Texts must be a JSON array of strings');
			texts = parsed;
		} else {
			texts = value.split(/\r?\n/);
		}
	}
	const result: string[] = [];
	for (const t of texts) {
		if (typeof t !== 'string') throw new InvalidInputError('Every text must be a string');
		if (t.trim()) result.push(t);
	}
	if (result.length === 0) throw new InvalidInputError('Add at least one text to embed');
	if (result.length > EMBED_MAX_INPUTS) {
		throw new InvalidInputError(`Too many texts (${result.length}); the worker accepts at most ${EMBED_MAX_INPUTS} per job`);
	}
	return result;
}

/**
 * Tempelkan `kind` ke job. Kosong = job tidak diubah sama sekali (payload identik dengan node 0.1.x,
 * jadi tetap jalan di gateway V2). `schema_version` tidak diisi: gateway V3 mengisinya otomatis.
 */
export function applyKind<T extends Record<string, unknown>>(job: T, kind: unknown): T {
	const value = String(kind ?? '').trim();
	if (!value) return job;
	if (!KIND_PATTERN.test(value)) {
		throw new InvalidInputError(`Invalid job kind "${value}": 2-32 characters, lowercase letters, digits or "-", starting with a letter`);
	}
	return { ...job, kind: value };
}

/**
 * Tempelkan `data_class` (Langkah 13.1b). `sensitive` (bawaan) = job tidak diubah sama sekali: gateway menganggap
 * job tanpa `data_class` sensitif, jadi payload tetap kompatibel dengan gateway lama. `normal` = boleh ke rute cloud.
 */
export function applyDataClass<T extends Record<string, unknown>>(job: T, dataClass: unknown): T {
	const value = String(dataClass ?? '').trim();
	if (!value || value === 'sensitive') return job;
	if (value !== 'normal') {
		throw new InvalidInputError(`Invalid data class "${value}": use "sensitive" or "normal"`);
	}
	return { ...job, data_class: 'normal' };
}

/**
 * Tempelkan `routing.escalate_on_fail` (Langkah 13.3). Mati (bawaan) = job tidak diubah. Hidup = rute lokal boleh
 * menyerahkan job ke rute cloud bila gagal (tabel rute `escalate`), jadi job wajib `data_class: normal`.
 */
export function applyEscalation<T extends Record<string, unknown>>(job: T, escalate: unknown): T {
	if (escalate !== true) return job;
	if (job.data_class !== 'normal') {
		throw new InvalidInputError('Escalate on Fail needs Data Class "Normal": sensitive jobs never go to the cloud');
	}
	return { ...job, routing: { escalate_on_fail: true } };
}

export interface KindOption {
	name: string;
	value: string;
	description?: string;
}

/** Opsi dropdown "Job Kind" dari respons `GET /v1/routes`. Selalu diawali opsi rute bawaan (nilai kosong). */
export function kindOptions(body: unknown, task: 'chat' | 'embedding' = 'chat'): KindOption[] {
	const options: KindOption[] = [{ name: 'Default Route', value: '', description: 'No kind: the gateway default' }];
	const routes = body && typeof body === 'object' ? (body as { routes?: unknown }).routes : undefined;
	if (!Array.isArray(routes)) return options;
	const defaultKind = (body as { default_kind?: unknown }).default_kind;
	for (const r of routes) {
		if (!r || typeof r !== 'object') continue;
		const { kind, backend_id: backend, task: routeTask, provider } = r as Record<string, unknown>;
		if (typeof kind !== 'string' || !kind) continue;
		const routeKind = routeTask === 'embedding' ? 'embedding' : 'chat';
		if (routeKind !== task) continue;
		const notes = [
			provider === 'cloud' ? 'CLOUD: needs Data Class = Normal' : '',
			backend ? `backend ${String(backend)}` : '',
			kind === defaultKind ? 'default' : '',
		]
			.filter(Boolean)
			.join(', ');
		options.push({ name: kind, value: kind, description: notes || undefined });
	}
	return options;
}

/** Bentuk keluaran item n8n: field penting di level atas, objek lengkap tetap ada di `result`. */
export function toItem(view: JobView): Record<string, unknown> {
	const result = view.result ?? null;
	return {
		job_id: view.job_id,
		status: view.status,
		output: result?.output ?? null,
		model: result?.model ?? null,
		finish_reason: result?.finish_reason ?? null,
		usage: result?.usage ?? null,
		duration_ms: result?.duration_ms ?? null,
		attempts: view.attempts ?? result?.attempt ?? null,
		error: view.error ?? null,
		output_type: result?.output_type ?? (result ? 'text' : null),
		embedding: result?.embedding ?? null,
		dim: result?.dim ?? null,
		result,
	};
}
