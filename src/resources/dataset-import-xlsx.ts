import { invalidInput, } from "./dataset-import-common.js";

/** Largest total uncompressed size of an XLSX archive's members (a zip-bomb guard). */
export const XLSX_MAX_UNCOMPRESSED_BYTES = 256 * 1024 * 1024;

const MAX_ARCHIVE_ENTRIES = 10_000;
const EOCD_SIGNATURE = 0x06054b50;
const CENTRAL_SIGNATURE = 0x02014b50;
const OLE_MAGIC = [0xD0, 0xCF, 0x11, 0xE0,];

export interface XlsxInspection {
	sheets: number;
}

/**
 * Check an XLSX workbook's ZIP structure without unpacking it: a readable
 * central directory, no encryption or ZIP64, a bounded uncompressed size,
 * `xl/workbook.xml`, and exactly one worksheet. The upload is the original
 * file; DSS itself parses the cells, so nothing here reads values.
 */
export function inspectXlsx(bytes: Uint8Array, datasetName: string,): XlsxInspection {
	if (OLE_MAGIC.every((byte, index,) => bytes[index] === byte,)) {
		throw invalidInput(
			"This is a legacy .xls or password-protected workbook, not an XLSX file.",
			datasetName,
			"Save it as .xlsx without a password and retry.",
		);
	}
	const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength,);
	let eocd = -1;
	for (let index = bytes.length - 22; index >= Math.max(0, bytes.length - 22 - 0xFFFF,); index--) {
		if (view.getUint32(index, true,) === EOCD_SIGNATURE) {
			eocd = index;
			break;
		}
	}
	if (eocd === -1) {
		throw invalidInput("File is not a valid XLSX (ZIP) archive.", datasetName,);
	}
	const entryCount = view.getUint16(eocd + 10, true,);
	const directorySize = view.getUint32(eocd + 12, true,);
	const directoryOffset = view.getUint32(eocd + 16, true,);
	if (entryCount === 0xFFFF || directorySize === 0xFFFFFFFF || directoryOffset === 0xFFFFFFFF) {
		throw invalidInput("ZIP64 archives are not supported for XLSX import.", datasetName,);
	}
	if (entryCount > MAX_ARCHIVE_ENTRIES || directoryOffset + directorySize > bytes.length) {
		throw invalidInput("File is not a valid XLSX (ZIP) archive.", datasetName,);
	}
	const names: string[] = [];
	let uncompressed = 0;
	let offset = directoryOffset;
	const decoder = new TextDecoder();
	for (let entry = 0; entry < entryCount; entry++) {
		if (offset + 46 > bytes.length || view.getUint32(offset, true,) !== CENTRAL_SIGNATURE) {
			throw invalidInput("File is not a valid XLSX (ZIP) archive.", datasetName,);
		}
		const flags = view.getUint16(offset + 8, true,);
		const size = view.getUint32(offset + 24, true,);
		const nameLength = view.getUint16(offset + 28, true,);
		const extraLength = view.getUint16(offset + 30, true,);
		const commentLength = view.getUint16(offset + 32, true,);
		if (flags & 1) {
			throw invalidInput(
				"The workbook is encrypted; import-file cannot read it.",
				datasetName,
				"Remove the password and retry.",
			);
		}
		uncompressed += size;
		names.push(decoder.decode(bytes.subarray(offset + 46, offset + 46 + nameLength,),),);
		offset += 46 + nameLength + extraLength + commentLength;
	}
	if (uncompressed > XLSX_MAX_UNCOMPRESSED_BYTES) {
		throw invalidInput(
			`The workbook unpacks to ${uncompressed} bytes; import-file accepts at most ${XLSX_MAX_UNCOMPRESSED_BYTES}.`,
			datasetName,
			"Split the workbook, or load larger tables through a connection-backed dataset or a recipe.",
		);
	}
	if (!names.includes("xl/workbook.xml",)) {
		throw invalidInput("The archive is not an XLSX workbook (no xl/workbook.xml).", datasetName,);
	}
	const sheets = names.filter((name,) => /^xl\/worksheets\/[^/]+\.xml$/.test(name,),).length;
	if (sheets === 0) {
		throw invalidInput("The workbook has no worksheets.", datasetName,);
	}
	if (sheets > 1) {
		throw invalidInput(
			`The workbook has ${sheets} worksheets; import-file loads a single-sheet workbook.`,
			datasetName,
			"Import it natively and pick the sheet (dss dataset import-file NAME FILE --native --sheet SHEET), or export the sheet to its own workbook or to CSV.",
		);
	}
	return { sheets, };
}
