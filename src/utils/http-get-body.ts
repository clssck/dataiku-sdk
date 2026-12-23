import { type IncomingHttpHeaders, request as httpRequest } from "node:http";
import { request as httpsRequest } from "node:https";

/** Fixed outcome of one GET exchange that carried a request body. */
export interface GetWithBodyResult {
	status: number;
	statusText: string;
	headers: IncomingHttpHeaders;
	/** Response body decoded as UTF-8, at most `maxBytes` bytes of it. */
	text: string;
	/** True when the body exceeded `maxBytes`; `text` is then the retained prefix. */
	truncated: boolean;
}

export interface GetWithBodyOptions {
	/** Absolute http(s) URL. Never rewritten; no redirect is followed. */
	url: string;
	headers: Record<string, string>;
	/** Already serialized request body. */
	body: string;
	/** One deadline for the whole exchange: connect, send, headers, and body read. */
	timeoutMs: number;
	/** Cap on retained response bytes; the rest is discarded and the socket destroyed. */
	maxBytes: number;
	/** TLS verification settings of the owning client (https only). Unset = Node defaults. */
	tls?: { rejectUnauthorized?: boolean; ca?: string[] };
}

/** Raised on the one transport failure the caller cannot read off a status code. */
export class GetWithBodyTimeoutError extends Error {
	constructor(public readonly timeoutMs: number) {
		super(`Request timed out after ${timeoutMs}ms`);
		this.name = "GetWithBodyTimeoutError";
	}
}

/** Transport failure with no HTTP status: unsupported scheme, or the peer closed before the response ended. */
export class GetWithBodyTransportError extends Error {
	constructor(message: string) {
		super(message);
		this.name = "GetWithBodyTransportError";
	}
}

/**
 * Issue `GET url` with a JSON body, which `fetch` forbids but a few DSS REST
 * endpoints require (e.g. `models-snippets`). It reuses the client's scheme,
 * credentials and TLS settings, makes exactly one attempt (no retry), never
 * follows a redirect (the caller sees the 3xx), and bounds both the time and
 * the number of retained response bytes.
 */
export function getWithBody(options: GetWithBodyOptions): Promise<GetWithBodyResult> {
	const { promise, resolve, reject } = Promise.withResolvers<GetWithBodyResult>();
	const url = new URL(options.url);
	if (url.protocol !== "https:" && url.protocol !== "http:") {
		reject(new GetWithBodyTransportError(`Unsupported URL scheme ${url.protocol}`));
		return promise;
	}
	const send = url.protocol === "https:" ? httpsRequest : httpRequest;
	const payload = Buffer.from(options.body, "utf8");
	let settled = false;
	const finish = (action: () => void): void => {
		if (settled) return;
		settled = true;
		clearTimeout(timer);
		action();
	};
	const req = send(
		url,
		{
			method: "GET",
			headers: { ...options.headers, "Content-Length": String(payload.byteLength) },
			...(url.protocol === "https:" && options.tls ? options.tls : {}),
		},
		(res) => {
			const chunks: Buffer[] = [];
			let retained = 0;
			let truncated = false;
			res.on("data", (chunk: Buffer) => {
				if (truncated) return;
				const room = options.maxBytes - retained;
				if (chunk.byteLength > room) {
					if (room > 0) chunks.push(chunk.subarray(0, room));
					retained = options.maxBytes;
					truncated = true;
					res.destroy();
					return;
				}
				chunks.push(chunk);
				retained += chunk.byteLength;
			});
			const complete = (): void =>
				finish(() =>
					resolve({
						status: res.statusCode ?? 0,
						statusText: res.statusMessage ?? "",
						headers: res.headers,
						text: new TextDecoder().decode(Buffer.concat(chunks)),
						truncated,
					}),
				);
			res.on("end", complete);
			res.on("close", () => {
				// A body we cut ourselves ends the exchange; any other early close is a failure.
				if (truncated) complete();
				else {
					finish(() =>
						reject(
							new GetWithBodyTransportError("Connection closed before the response completed"),
						),
					);
				}
			});
			res.on("error", (error) => {
				if (!truncated) finish(() => reject(error));
			});
		},
	);
	const timer = setTimeout(() => {
		finish(() => {
			req.destroy();
			reject(new GetWithBodyTimeoutError(options.timeoutMs));
		});
	}, options.timeoutMs);
	req.on("error", (error) => finish(() => reject(error)));
	req.end(payload);
	return promise;
}
