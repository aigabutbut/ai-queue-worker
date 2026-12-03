import type {
	IAuthenticateGeneric,
	ICredentialTestRequest,
	ICredentialType,
	INodeProperties,
} from 'n8n-workflow';

export class AiQueueApi implements ICredentialType {
	name = 'aiQueueApi';

	displayName = 'AI Queue API';

	icon = { light: 'file:../nodes/AiQueue/aiQueue.svg', dark: 'file:../nodes/AiQueue/aiQueue.dark.svg' } as const;

	documentationUrl = 'https://github.com/aigabutbut/ai-queue-worker/tree/main/integrations/n8n-nodes-ai-queue#credentials';

	properties: INodeProperties[] = [
		{
			displayName: 'Gateway URL',
			name: 'baseUrl',
			type: 'string',
			default: 'http://localhost:8088',
			placeholder: 'http://ai-queue-gateway:8088',
			description: 'Base URL of the ai-queue-worker HTTP gateway (without /v1)',
			required: true,
		},
		{
			displayName: 'API Key',
			name: 'apiKey',
			type: 'string',
			typeOptions: { password: true },
			default: '',
			description: 'Value of GATEWAY_API_KEY. Leave empty only if the gateway runs without a key.',
		},
	];

	authenticate: IAuthenticateGeneric = {
		type: 'generic',
		properties: {
			headers: {
				'X-API-Key': '={{$credentials.apiKey}}',
			},
		},
	};

	// Gateway tidak punya endpoint ber-auth tanpa efek samping. Status HTTP diabaikan lalu isi respons dinilai:
	// key salah → 401 {"error":"unauthorized"}; NATS putus → 503 {"status":"unavailable"};
	// key benar → 404 {"status":"unknown"} untuk job pemeriksa yang memang tidak ada.
	// (n8n hanya menerapkan aturan `responseCode` bila request melempar error, jadi dipakai `responseSuccessBody`.)
	test: ICredentialTestRequest = {
		request: {
			baseURL: '={{$credentials.baseUrl.replace(/\\/+$/, "")}}',
			url: '/v1/jobs/n8n-credential-check',
			method: 'GET',
			ignoreHttpStatusErrors: true,
		},
		rules: [
			{
				type: 'responseSuccessBody',
				properties: { key: 'error', value: 'unauthorized', message: 'API key rejected by the gateway (HTTP 401)' },
			},
			{
				type: 'responseSuccessBody',
				properties: { key: 'status', value: 'unavailable', message: 'Gateway is up but cannot reach NATS (HTTP 503)' },
			},
		],
	};
}
