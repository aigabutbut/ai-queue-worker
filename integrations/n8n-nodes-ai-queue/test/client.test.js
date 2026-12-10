// Uji logika tunggu/ulang klien gateway (hasil build di dist/). Jalankan: npm test
const test = require('node:test');
const assert = require('node:assert/strict');

const {
	EMBED_MAX_INPUTS,
	GatewayError,
	InvalidInputError,
	JOB_ID_PATTERN,
	applyDataClass,
	applyEscalation,
	applyKind,
	generateJobId,
	isUnreachable,
	kindOptions,
	parseTexts,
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

test('gateway restart (koneksi ditolak) ditunggu seperti 503, job_id sama', async () => {
	const refused = () => {
		throw Object.assign(new Error('The service refused the connection - perhaps it is offline'), {
			cause: { code: 'ECONNREFUSED' },
		});
	};
	const g = fakeGateway([{ statusCode: 202, body: queued }, refused, refused, { statusCode: 200, body: done }]);
	const view = await waitForJob(g.request, g.sleep, { job }, { waitSeconds: 300, now: g.now });
	assert.equal(view.status, 'completed');
	assert.deepEqual(g.calls.map((c) => c.method), ['POST', 'GET', 'GET', 'GET']);
	assert.deepEqual(g.sleeps, [5000, 5000]);
});

test('gateway mati terus berhenti dengan GatewayError 503; error lain tidak diulang', async () => {
	const reset = () => {
		throw Object.assign(new Error('socket hang up'), { code: 'ECONNRESET' });
	};
	const g = fakeGateway(Array(20).fill(reset));
	await assert.rejects(
		waitForJob(g.request, g.sleep, { job }, { waitSeconds: 0, now: g.now }),
		(err) => err instanceof GatewayError && err.statusCode === 503,
	);
	const bad = fakeGateway([() => { throw new Error('Invalid URL'); }]);
	await assert.rejects(waitForJob(bad.request, bad.sleep, { job }, { waitSeconds: 300, now: bad.now }), /Invalid URL/);
	assert.equal(bad.calls.length, 1);
	assert.equal(isUnreachable({ message: 'x', cause: { code: 'EAI_AGAIN' } }), true);
	assert.equal(isUnreachable(new Error('API key ditolak')), false);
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

// ------------------------------------------------------------- V3: kind + embedding

test('applyKind: kosong tidak mengubah payload sama sekali (kompatibel gateway V2)', () => {
	for (const kind of ['', '   ', undefined, null]) {
		const out = applyKind(job, kind);
		assert.equal(out, job, 'objek yang sama, bukan salinan');
		assert.deepEqual(Object.keys(out), ['job_id', 'prompt', 'params']);
		assert.equal('schema_version' in out, false);
	}
});

test('applyKind: kind valid ditempel tanpa schema_version, kind tidak valid ditolak', () => {
	const out = applyKind(job, ' analysis ');
	assert.deepEqual(out, { ...job, kind: 'analysis' });
	assert.equal(job.kind, undefined, 'job asli tidak diubah');
	assert.equal('schema_version' in out, false, 'gateway V3 mengisi schema_version sendiri');
	for (const bad of ['Coding', 'a', '9x', 'has_underscore', 'x'.repeat(33)]) {
		assert.throws(() => applyKind(job, bad), InvalidInputError, bad);
	}
});

test('applyDataClass: sensitive/kosong tidak mengubah payload, normal ditempel, nilai lain ditolak', () => {
	for (const v of ['', 'sensitive', undefined, null]) {
		assert.equal(applyDataClass(job, v), job);
	}
	assert.deepEqual(applyDataClass(job, 'normal'), { ...job, data_class: 'normal' });
	assert.equal(job.data_class, undefined, 'job asli tidak diubah');
	assert.throws(() => applyDataClass(job, 'public'), InvalidInputError);
});

test('kindOptions: rute cloud diberi catatan Data Class', () => {
	const opts = kindOptions({ routes: [{ kind: 'cloud-analysis', backend_id: '9router', task: 'chat', provider: 'cloud' }] });
	assert.match(opts[1].description, /CLOUD/);
});

test('parseTexts: satu teks per baris, baris kosong dibuang', () => {
	assert.deepEqual(parseTexts('satu\r\n\n  dua  \n'), ['satu', '  dua  ']);
});

test('parseTexts: array JSON (string atau array asli dari expression)', () => {
	assert.deepEqual(parseTexts('["a", "b\\nc"]'), ['a', 'b\nc']);
	assert.deepEqual(parseTexts(['x', '', 'y']), ['x', 'y']);
});

test('parseTexts: input tidak valid ditolak dengan pesan jelas', () => {
	const cases = [
		['', /at least one/],
		['\n \n', /at least one/],
		['[1, 2]', /must be a string/],
		['[not json', /could not be parsed/],
		[Array(EMBED_MAX_INPUTS + 1).fill('t'), /Too many texts/],
	];
	for (const [raw, pattern] of cases) {
		assert.throws(() => parseTexts(raw), (err) => err instanceof InvalidInputError && pattern.test(err.message));
	}
	assert.equal(parseTexts(Array(EMBED_MAX_INPUTS).fill('t')).length, EMBED_MAX_INPUTS);
});

const routesBody = {
	routing: true,
	default_kind: 'general',
	routes: [
		{ kind: 'analysis', subject: 'jobs.ai.kind.analysis', backend_id: 'pc-qwen', task: 'chat' },
		{ kind: 'embed', subject: 'jobs.ai.kind.embed', backend_id: 'pc-embed', task: 'embedding' },
		{ kind: 'general', subject: 'jobs.ai.process', backend_id: 'vm-gptoss', task: 'chat' },
	],
};

test('kindOptions: rute dipilah per task, Default Route selalu pertama', () => {
	const chat = kindOptions(routesBody, 'chat');
	assert.deepEqual(chat.map((o) => o.value), ['', 'analysis', 'general']);
	assert.match(chat[2].description, /backend vm-gptoss, default/);
	assert.deepEqual(kindOptions(routesBody, 'embedding').map((o) => o.value), ['', 'embed']);
});

test('kindOptions: gateway tanpa routing / gateway lama / respons aneh → hanya Default Route', () => {
	for (const body of [{ routing: false, default_kind: null, routes: [] }, null, '<html>', { routes: [null, { kind: 5 }] }]) {
		assert.deepEqual(kindOptions(body).map((o) => o.value), ['']);
	}
});

test('toItem: hasil embedding menaruh embedding dan dim di level atas', () => {
	const vectors = [[0.1, 0.2], [0.3, 0.4]];
	const view = {
		job_id: 'e-1',
		status: 'completed',
		attempts: 1,
		error: null,
		result: { job_id: 'e-1', output: '', output_type: 'embedding', embedding: vectors, dim: 2, model: 'e5' },
	};
	const item = toItem(view);
	assert.equal(item.output_type, 'embedding');
	assert.deepEqual(item.embedding, vectors);
	assert.equal(item.dim, 2);
	assert.equal(toItem(done).output_type, 'text', 'hasil worker lama tanpa output_type = text');
	assert.equal(toItem(queued).output_type, null);
});

test('embedding: job dikirim apa adanya dan hasil besar dari stream diterima', async () => {
	const ejob = applyKind({ job_id: 'e-2', task: 'embedding', input: parseTexts('a\nb') }, 'embed');
	const result = { job_id: 'e-2', output: '', output_type: 'embedding', embedding: [[1], [2]], dim: 1 };
	const g = fakeGateway([{ statusCode: 200, body: { job_id: 'e-2', status: 'completed', result_stored: false, result } }]);
	const view = await waitForJob(g.request, g.sleep, { job: ejob }, { waitSeconds: 60, now: g.now });
	assert.deepEqual(g.calls[0].body, { job_id: 'e-2', task: 'embedding', input: ['a', 'b'], kind: 'embed' });
	assert.equal(toItem(view).dim, 1);
});

test('applyEscalation: mati tidak mengubah payload, hidup butuh data_class normal', () => {
	for (const v of [false, undefined, null, 'true']) {
		assert.equal(applyEscalation(job, v), job);
	}
	const normal = { ...job, data_class: 'normal' };
	assert.deepEqual(applyEscalation(normal, true), { ...normal, routing: { escalate_on_fail: true } });
	assert.throws(() => applyEscalation(job, true), InvalidInputError);
});
