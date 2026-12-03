import type {
	IDataObject,
	IExecuteFunctions,
	IHttpRequestOptions,
	INodeExecutionData,
	INodeProperties,
	INodeType,
	INodeTypeDescription,
	JsonObject,
} from 'n8n-workflow';
import { NodeApiError, NodeConnectionTypes, NodeOperationError, sleep } from 'n8n-workflow';

import {
	GatewayError,
	type GatewayRequest,
	type GatewayResponse,
	JOB_ID_PATTERN,
	generateJobId,
	isTerminal,
	toItem,
	waitForJob,
} from './client';

const JOB_OPS = ['run', 'submit'];

const operationField: INodeProperties = {
	displayName: 'Operation',
	name: 'operation',
	type: 'options',
	noDataExpression: true,
	options: [
		{
			name: 'Run',
			value: 'run',
			description: 'Queue a job and wait for the answer',
			action: 'Run an AI job and wait for the answer',
		},
		{
			name: 'Submit',
			value: 'submit',
			description: 'Queue a job without waiting; fetch the answer later with Get',
			action: 'Submit an AI job',
		},
		{
			name: 'Get',
			value: 'get',
			description: 'Get the status or answer of a job',
			action: 'Get an AI job',
		},
	],
	default: 'run',
};

const jobFields: INodeProperties[] = [
	{
		displayName: 'Job ID',
		name: 'jobId',
		type: 'string',
		required: true,
		default: '',
		displayOptions: { show: { operation: ['get'] } },
		description: 'ID returned by Submit or Run',
	},
	{
		displayName: 'Input',
		name: 'inputType',
		type: 'options',
		noDataExpression: true,
		displayOptions: { show: { operation: JOB_OPS } },
		options: [
			{ name: 'Prompt', value: 'prompt', description: 'A single user prompt' },
			{ name: 'Messages', value: 'messages', description: 'A full chat history' },
		],
		default: 'prompt',
	},
	{
		displayName: 'Prompt',
		name: 'prompt',
		type: 'string',
		required: true,
		typeOptions: { rows: 4 },
		default: '',
		displayOptions: { show: { operation: JOB_OPS, inputType: ['prompt'] } },
		description: 'What to ask the model',
	},
	{
		displayName: 'Messages',
		name: 'messages',
		type: 'fixedCollection',
		typeOptions: { multipleValues: true, sortable: true },
		placeholder: 'Add Message',
		default: {},
		displayOptions: { show: { operation: JOB_OPS, inputType: ['messages'] } },
		options: [
			{
				name: 'values',
				displayName: 'Message',
				values: [
					{
						displayName: 'Role',
						name: 'role',
						type: 'options',
						options: [
							{ name: 'System', value: 'system' },
							{ name: 'User', value: 'user' },
							{ name: 'Assistant', value: 'assistant' },
						],
						default: 'user',
					},
					{
						displayName: 'Content',
						name: 'content',
						type: 'string',
						typeOptions: { rows: 2 },
						default: '',
					},
				],
			},
		],
	},
	{
		displayName: 'Wait Timeout (Seconds)',
		name: 'waitSeconds',
		type: 'number',
		typeOptions: { minValue: 1 },
		default: 300,
		displayOptions: { show: { operation: ['run'] } },
		description:
			'How long to wait for the answer. Reasoning models on a busy GPU can take minutes; the job keeps running if this runs out.',
	},
	{
		displayName: 'Wait Timeout (Seconds)',
		name: 'waitSeconds',
		type: 'number',
		typeOptions: { minValue: 0 },
		default: 0,
		displayOptions: { show: { operation: ['get'] } },
		description: 'Wait up to this long for the job to finish. 0 returns the current status immediately.',
	},
	{
		displayName: 'Options',
		name: 'options',
		type: 'collection',
		placeholder: 'Add Option',
		default: {},
		displayOptions: { show: { operation: JOB_OPS } },
		options: [
			{
				displayName: 'Custom Job ID',
				name: 'jobId',
				type: 'string',
				default: '',
				description:
					'Stable ID for idempotency: sending the same ID again returns the stored answer instead of running the model twice. Empty generates one.',
			},
			{
				displayName: 'Fail on Job Failure',
				name: 'failOnJobFailure',
				type: 'boolean',
				default: true,
				description:
					'Whether a job that ends as failed (dead-lettered) should raise an error. Off returns it as an item with status "failed".',
			},
			{
				displayName: 'Frequency Penalty',
				name: 'frequencyPenalty',
				type: 'number',
				typeOptions: { minValue: -2, maxValue: 2, numberPrecision: 2 },
				default: 0,
			},
			{
				displayName: 'Max Tokens',
				name: 'maxTokens',
				type: 'number',
				typeOptions: { minValue: 1 },
				default: 1024,
				description:
					'Upper bound for the answer. Reasoning models (gpt-oss, qwen3) spend tokens thinking first, so keep this at 1024 or more.',
			},
			{
				displayName: 'Metadata (JSON)',
				name: 'metadata',
				type: 'json',
				default: '{}',
				description: 'Free-form object stored with the job and returned with the result',
			},
			{
				displayName: 'Model',
				name: 'model',
				type: 'string',
				default: '',
				description: 'Model name to request. Empty uses the worker default (LLM_MODEL).',
			},
			{
				displayName: 'Presence Penalty',
				name: 'presencePenalty',
				type: 'number',
				typeOptions: { minValue: -2, maxValue: 2, numberPrecision: 2 },
				default: 0,
			},
			{
				displayName: 'Seed',
				name: 'seed',
				type: 'number',
				default: 0,
				description: 'Fixed seed for reproducible sampling',
			},
			{
				displayName: 'Stop Sequences',
				name: 'stop',
				type: 'string',
				default: '',
				description: 'Comma-separated strings where generation stops (max 8)',
			},
			{
				displayName: 'System Prompt',
				name: 'systemPrompt',
				type: 'string',
				typeOptions: { rows: 3 },
				default: '',
				description: 'Instructions placed before the prompt or messages',
			},
			{
				displayName: 'Temperature',
				name: 'temperature',
				type: 'number',
				typeOptions: { minValue: 0, maxValue: 2, numberPrecision: 2 },
				default: 0.7,
			},
			{
				displayName: 'Top K',
				name: 'topK',
				type: 'number',
				typeOptions: { minValue: 0, maxValue: 1000 },
				default: 40,
			},
			{
				displayName: 'Top P',
				name: 'topP',
				type: 'number',
				typeOptions: { minValue: 0, maxValue: 1, numberPrecision: 2 },
				default: 0.95,
			},
		],
	},
];

/** Metadata dari UI (string JSON atau objek). Mengembalikan null bila bukan objek JSON yang valid. */
function parseMetadata(raw: unknown): IDataObject | null {
	if (raw === undefined || raw === null || raw === '') return {};
	let value: unknown = raw;
	if (typeof raw === 'string') {
		try {
			value = JSON.parse(raw);
		} catch {
			return null;
		}
	}
	return value && typeof value === 'object' && !Array.isArray(value) ? (value as IDataObject) : null;
}

function buildJob(ctx: IExecuteFunctions, i: number, options: IDataObject): IDataObject & { job_id: string } {
	const jobId = String(options.jobId ?? '').trim() || generateJobId();
	if (!JOB_ID_PATTERN.test(jobId)) {
		throw new NodeOperationError(
			ctx.getNode(),
			`Invalid Job ID "${jobId}": use letters, digits, "-" or "_" (max 128, must start with a letter or digit)`,
			{ itemIndex: i },
		);
	}

	const job: IDataObject & { job_id: string } = { job_id: jobId };
	const inputType = ctx.getNodeParameter('inputType', i) as string;
	if (inputType === 'messages') {
		const collection = ctx.getNodeParameter('messages', i, {}) as { values?: IDataObject[] };
		const messages = (collection.values ?? []).map((m) => ({ role: m.role, content: m.content }));
		if (messages.length === 0) {
			throw new NodeOperationError(ctx.getNode(), 'Add at least one message', { itemIndex: i });
		}
		job.messages = messages;
	} else {
		const prompt = ctx.getNodeParameter('prompt', i) as string;
		if (!prompt.trim()) {
			throw new NodeOperationError(ctx.getNode(), 'Prompt is empty', { itemIndex: i });
		}
		job.prompt = prompt;
	}

	if (options.systemPrompt) job.system_prompt = options.systemPrompt;
	if (options.model) job.model = options.model;

	const params: IDataObject = { max_tokens: options.maxTokens ?? 1024 };
	const mapping: Array<[string, string]> = [
		['temperature', 'temperature'],
		['topP', 'top_p'],
		['topK', 'top_k'],
		['seed', 'seed'],
		['presencePenalty', 'presence_penalty'],
		['frequencyPenalty', 'frequency_penalty'],
	];
	for (const [from, to] of mapping) {
		if (options[from] !== undefined) params[to] = options[from];
	}
	if (options.stop) {
		params.stop = String(options.stop)
			.split(',')
			.map((s) => s.trim())
			.filter(Boolean)
			.slice(0, 8);
	}
	job.params = params;

	const metadata = parseMetadata(options.metadata);
	if (metadata === null) {
		throw new NodeOperationError(ctx.getNode(), 'Metadata must be a JSON object', { itemIndex: i });
	}
	job.metadata = {
		source: 'n8n',
		workflow_id: ctx.getWorkflow().id,
		execution_id: ctx.getExecutionId(),
		node: ctx.getNode().name,
		...metadata,
	};
	return job;
}

export class AiQueue implements INodeType {
	description: INodeTypeDescription = {
		displayName: 'AI Queue',
		name: 'aiQueue',
		icon: { light: 'file:aiQueue.svg', dark: 'file:aiQueue.dark.svg' },
		group: ['transform'],
		version: [1],
		subtitle: '={{$parameter["operation"]}}',
		description: 'Run prompts on a local llama.cpp model through the ai-queue-worker job queue',
		defaults: {
			name: 'AI Queue',
		},
		inputs: [NodeConnectionTypes.Main],
		outputs: [NodeConnectionTypes.Main],
		usableAsTool: true,
		credentials: [
			{
				name: 'aiQueueApi',
				required: true,
			},
		],
		properties: [operationField, ...jobFields],
	};

	async execute(this: IExecuteFunctions): Promise<INodeExecutionData[][]> {
		const items = this.getInputData();
		const returnData: INodeExecutionData[] = [];
		const credentials = await this.getCredentials('aiQueueApi');
		const baseUrl = String(credentials.baseUrl ?? '').replace(/\/+$/, '');

		const request = async (req: GatewayRequest): Promise<GatewayResponse> => {
			const options: IHttpRequestOptions = {
				method: req.method,
				url: `${baseUrl}${req.path}`,
				qs: req.qs,
				body: req.body,
				json: true,
				timeout: req.timeoutMs,
				returnFullResponse: true,
				ignoreHttpStatusErrors: true,
			};
			const response = (await this.helpers.httpRequestWithAuthentication.call(
				this,
				'aiQueueApi',
				options,
			)) as { statusCode: number; body: unknown; headers?: Record<string, unknown> };
			return { statusCode: response.statusCode, body: response.body, headers: response.headers };
		};

		for (let i = 0; i < items.length; i++) {
			try {
				const operation = this.getNodeParameter('operation', i) as string;
				let view;
				let failOnJobFailure = true;

				if (operation === 'get') {
					const jobId = (this.getNodeParameter('jobId', i) as string).trim();
					const waitSeconds = this.getNodeParameter('waitSeconds', i, 0) as number;
					view = await waitForJob(request, sleep, { jobId }, { waitSeconds });
					failOnJobFailure = false;
				} else if (JOB_OPS.includes(operation)) {
					const options = this.getNodeParameter('options', i, {}) as IDataObject;
					failOnJobFailure = options.failOnJobFailure !== false;
					const job = buildJob(this, i, options);
					const waitSeconds = operation === 'run' ? (this.getNodeParameter('waitSeconds', i) as number) : 0;
					view = await waitForJob(request, sleep, { job }, { waitSeconds });
					if (operation === 'run' && !isTerminal(view)) {
						throw new NodeOperationError(
							this.getNode(),
							`Job ${view.job_id} is still ${view.status} after ${waitSeconds}s`,
							{
								itemIndex: i,
								description:
									'The job keeps running in the queue. Raise "Wait Timeout", or use the Get operation later with this Job ID.',
							},
						);
					}
				} else {
					throw new NodeOperationError(this.getNode(), `Unknown operation: ${operation}`, { itemIndex: i });
				}

				if (failOnJobFailure && view.status === 'failed') {
					throw new NodeOperationError(this.getNode(), `Job ${view.job_id} failed: ${view.error ?? 'unknown error'}`, {
						itemIndex: i,
						description: 'The job was moved to the dead-letter queue (jobs.ai.dlq) by ai-queue-worker.',
					});
				}
				returnData.push({ json: toItem(view) as IDataObject, pairedItem: { item: i } });
			} catch (error) {
				if (this.continueOnFail()) {
					returnData.push({ json: { error: (error as Error).message }, pairedItem: { item: i } });
					continue;
				}
				if (error instanceof GatewayError) {
					throw new NodeApiError(this.getNode(), { message: error.message, body: error.body } as JsonObject, {
						itemIndex: i,
						message: error.message,
						httpCode: error.statusCode ? String(error.statusCode) : undefined,
					});
				}
				throw new NodeOperationError(this.getNode(), error as Error, { itemIndex: i });
			}
		}

		return [returnData];
	}
}
