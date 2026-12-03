/**
 * Klien gateway ai-queue-worker tanpa ketergantungan ke n8n, agar logika tunggu/ulang bisa diuji sendiri.
 *
 * Kontrak gateway:
 *   POST /v1/jobs?wait=N        → 200 (completed/failed) | 202 (belum selesai) | 400 | 401 | 503 (+Retry-After)
 *   GET  /v1/jobs/{id}?wait=N   → 200 | 202 | 404 (job tidak dikenal) | 401 | 503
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
		const response = submitted
			? await request({ method: 'GET', path: `/v1/jobs/${encodeURIComponent(jobId)}`, qs: { wait }, timeoutMs })
			: await request({
					method: 'POST',
					path: '/v1/jobs',
					qs: { wait },
					body: (target as { job: Record<string, unknown> }).job,
					timeoutMs,
				});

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
		result,
	};
}
