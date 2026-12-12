import { Tiktoken, } from "js-tiktoken/lite";
import o200kBase from "js-tiktoken/ranks/o200k_base";

export const TOKEN_PROXY = "o200k_base";

let encoder: Tiktoken | undefined;

/** Offline estimate of model-visible text, not the serving provider's token count. */
export function countProxyTokens(text: string,): number {
	if (!text) return 0;
	encoder ??= new Tiktoken(o200kBase,);
	// A tool result is ordinary text, even when it spells a reserved token literally.
	return encoder.encode(text, [], [],).length;
}
