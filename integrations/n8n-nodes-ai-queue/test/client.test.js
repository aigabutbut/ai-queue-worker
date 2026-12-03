// Uji logika tunggu/ulang klien gateway (hasil build di dist/). Jalankan: npm test
const test = require('node:test');
const assert = require('node:assert/strict');

const {
	GatewayError,
	JOB_ID_PATTERN,
	generateJobId,
	toItem,
	waitForJob,
} = require('../dist/nodes/AiQueue/client.js');

/** Gateway palsu: memutar daftar respons, mencatat request, dan memajukan jam virtual. */
function fakeGateway(responses, { stepMs = 0 } = {}) {
	const calls = [];
	const clock = { t: 0 };
	const request = async (req) => {
		calls.push(req);
		clock.t += stepMs;
		const next = responses.shift();
		if (!next) throw new Error('respons palsu habis');
		return typeof next === 'function' ? next(req) : next;
	};
	const sleeps = [];
	const sleep = async (ms) => {
		sleeps.push(ms);
		clock.t += ms;
	};
	return { request, sleep, calls, sleeps, now: () => clock.t, clock };
}

const job = { job_id: 'job-1', prompt: 'halo', params: { max_tokens: 1024 } };
const done = { job_id: 'job-1', status: 'completed', attempts: 1, error: null, result: { job_id: 'job-1', output: 'hai', model: 'm', duration_ms: 5 } };
const queued = { job_id: 'job-1', status: 'queued', attempts: 0, error: null, result: null };

test('run: POST lalu long-poll GET sampai completed', async () => {
	const g = fakeGateway([
		{ statusCode: 202, body: queued },
		{ statusCode: 202, body: { ...queued, status: 'processing' } },
		{ statusCode: 200, body: done },
	], { stepMs: 60_000 });
	const view = await waitForJob(g.request, g.sleep, { job }, { waitSeconds: 300, now: g.now });

	assert.equal(view.status, 'completed');
	assert.deepEqual(g.calls.map((c) => `${c.method} ${c.path}`), ['POST /v1/jobs', 'GET /v1/jobs/job-1', 'GET /v1/jobs/job-1']);
	assert.equal(g.calls[0].qs.wait, 60, 'satu long-poll dibatasi 60 detik');
	assert.deepEqual(g.calls[0].body, job);
	assert.ok(g.calls[0].timeoutMs > 60_000, 'timeout HTTP lebih lama dari wait');
});

test('run: wait habis mengembalikan status terakhir (non-terminal)', async () => {
	const g = fakeGateway([
		{ statusCode: 202, body: queued },
		{ statusCode: 202, body: { ...queued, status: 'processing' } },
	], { stepMs: 60_000 });
	const view = await waitForJob(g.request, g.sleep, { job }, { waitSeconds: 90, now: g.now });
	assert.equal(view.status, 'processing');
	assert.equal(g.calls[1].qs.wait, 30, 'sisa waktu dipakai untuk poll terakhir');
});

test('submit (wait 0): satu POST, tanpa menunggu', async () => {
	const g = fakeGateway([{ statusCode: 202, body: queued }]);
	const view = await waitForJob(g.request, g.sleep, { job }, { waitSeconds: 0, now: g.now });
	assert.equal(view.status, 'queued');
	assert.equal(g.calls.length, 1);
	assert.equal(g.calls[0].qs.wait, 0);
});

test('job_id yang sudah selesai langsung mengembalikan hasil tersimpan', async () => {
	const g = fakeGateway([{ statusCode: 200, body: done }]);
	const view = await waitForJob(g.request, g.sleep, { job }, { waitSeconds: 300, now: g.now });
	assert.equal(view.result.output, 'hai');
	assert.equal(g.calls.length, 1);
});

test('503 (NATS restart) diulang dengan job_id sama sesuai Retry-After', async () => {
	const g = fakeGateway([
		{ statusCode: 503, body: { job_id: 'job-1', status: 'unavailable', error: 'NATS' }, headers: { 'retry-after': '5' } },
		{ statusCode: 200, body: done },
	]);
	const view = await waitForJob(g.request, g.sleep, { job }, { waitSeconds: 300, now: g.now });
	assert.equal(view.status, 'completed');
	assert.deepEqual(g.sleeps, [5000]);
	assert.deepEqual(g.calls.map((c) => c.method), ['POST', 'POST'], 'POST diulang karena job belum pasti masuk');
	assert.equal(g.calls[1].body.job_id, 'job-1');
});

test('503 setelah job diterima diulang sebagai GET, bukan POST', async () => {
	const g = fakeGateway([
		{ statusCode: 202, body: queued },
		{ statusCode: 503, body: { error: 'NATS' }, headers: {} },
		{ statusCode: 200, body: done },
	]);
	await waitForJob(g.request, g.sleep, { job }, { waitSeconds: 300, now: g.now });
	assert.deepEqual(g.calls.map((c) => c.method), ['POST', 'GET', 'GET']);
	assert.deepEqual(g.sleeps, [5000], 'tanpa Retry-After memakai 5 detik');
});

test('503 terus-menerus berhenti dengan GatewayError', async () => {
	const unavailable = { statusCode: 503, body: { error: 'NATS mati' }, headers: { 'retry-after': '10' } };
	const g = fakeGateway(Array(20).fill(unavailable));
	await assert.rejects(
		waitForJob(g.request, g.sleep, { job }, { waitSeconds: 0, now: g.now }),
		(err) => err instanceof GatewayError && err.statusCode === 503 && /NATS mati/.test(err.message),
	);
	assert.ok(g.now() <= 30_000, 'submit tetap bertoleransi minimal 30 detik');
	assert.ok(g.calls.length >= 3);
});

test('401 dan 400 tidak diulang', async () => {
	for (const [code, pattern] of [[401, /API key/], [400, /max_tokens 99999 melebihi/]]) {
		const g = fakeGateway([{ statusCode: code, body: { error: 'max_tokens 99999 melebihi batas 4096' } }]);
		await assert.rejects(
			waitForJob(g.request, g.sleep, { job }, { waitSeconds: 300, now: g.now }),
			(err) => err instanceof GatewayError && err.statusCode === code && pattern.test(err.message),
		);
		assert.equal(g.calls.length, 1);
	}
});

test('get: job tidak dikenal → 404', async () => {
	const g = fakeGateway([{ statusCode: 404, body: { job_id: 'x', status: 'unknown' } }]);
	await assert.rejects(
		waitForJob(g.request, g.sleep, { jobId: 'x' }, { waitSeconds: 0, now: g.now }),
		(err) => err.statusCode === 404,
	);
	assert.equal(g.calls[0].method, 'GET');
});

test('job_id di path di-encode', async () => {
	const g = fakeGateway([{ statusCode: 200, body: done }]);
	await waitForJob(g.request, g.sleep, { jobId: 'a/b' }, { waitSeconds: 0, now: g.now });
	assert.equal(g.calls[0].path, '/v1/jobs/a%2Fb');
});

test('respons tanpa status ditolak dengan jelas', async () => {
	const g = fakeGateway([{ statusCode: 200, body: '<html>proxy</html>' }]);
	await assert.rejects(waitForJob(g.request, g.sleep, { job }, { waitSeconds: 10, now: g.now }), /tidak dikenal/);
});

test('generateJobId cocok dengan pola job_id worker', () => {
	const ids = new Set(Array.from({ length: 200 }, () => generateJobId()));
	assert.equal(ids.size, 200);
	for (const id of ids) assert.match(id, JOB_ID_PATTERN);
});

test('toItem menaruh output dan metadata penting di level atas', () => {
	const item = toItem(done);
	assert.equal(item.output, 'hai');
	assert.equal(item.status, 'completed');
	assert.equal(item.attempts, 1);
	assert.equal(item.result.model, 'm');
	assert.equal(toItem({ ...queued }).output, null);
});
