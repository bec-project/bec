export type Fields = Record<string, unknown>;

export function isRecord(value: unknown): value is Fields {
  return (
    typeof value === "object" && value !== null && Object.getPrototypeOf(value) === Object.prototype
  );
}

/** Python dictionaries with binary keys need a Map to keep bytes distinct from text. */
export type Dictionary = Fields | Map<string | Uint8Array, unknown>;

export function isDictionary(value: unknown): value is Dictionary {
  if (!(value instanceof Map)) return isRecord(value);
  for (const key of value.keys()) {
    if (typeof key !== "string" && !(key instanceof Uint8Array)) return false;
  }
  return true;
}

export function hasOnlyKeys(value: unknown, keys: readonly string[]): value is Fields {
  return isRecord(value) && Object.keys(value).every(key => keys.includes(key));
}

export interface Message extends Fields {
  msg_type: string;
  metadata: Dictionary;
}

type Check = (data: Fields) => boolean;

export function defineModel<T extends Fields>(check: Check) {
  return {
    validate(value: unknown): value is T {
      return isRecord(value) && check(value);
    },
  };
}

export interface MessageDefinition<T extends Message> {
  name: string;
  msg_type: T["msg_type"];
  validate(value: unknown): value is T;
}

export function defineMessage<T extends Message>(
  name: string,
  msg_type: T["msg_type"],
  check: Check
): MessageDefinition<T> {
  return {
    name,
    msg_type,
    ...defineModel<T>(
      data => data.msg_type === msg_type && isDictionary(data.metadata) && check(data)
    ),
  };
}

export function arrayOf(value: unknown, check: (item: unknown) => boolean): boolean {
  if (!Array.isArray(value)) return false;
  // Array.every skips holes, which MessagePack would write as nil.
  for (let i = 0; i < value.length; i++) {
    if (!Object.hasOwn(value, i) || !check(value[i])) return false;
  }
  return true;
}

export function recordOf(value: unknown, check: (item: unknown) => boolean): boolean {
  return isRecord(value) && Object.values(value).every(check);
}

export function oneOf(value: unknown, ...options: unknown[]): boolean {
  return options.includes(value);
}
