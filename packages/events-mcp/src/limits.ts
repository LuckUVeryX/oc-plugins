export const bytes = (value: string): number => Buffer.byteLength(value, "utf-8");

export const MAX_EVENT_BYTES = 16_384;

export const MAX_CODE_BYTES = 65_536;
