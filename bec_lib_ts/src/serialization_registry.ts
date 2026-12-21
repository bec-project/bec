import { isRecord } from "./validation";

/** Return undefined from encode when the value belongs to another codec. */
export interface Codec {
  encode?(value: unknown, isRoot: boolean): { type_name: string; data: unknown } | undefined;
  decode(typeName: string, data: unknown): unknown;
}

/** Dispatch nested BEC wrappers independently of the transport format. */
export class SerializationRegistry {
  private readonly codecs = new Map<string, Codec>();

  register(name: string, codec: Codec): void {
    if (this.codecs.has(name)) throw new Error(`Duplicate codec: ${name}`);
    this.codecs.set(name, codec);
  }

  decode(value: unknown): unknown {
    return this.unpack(value, 0);
  }

  private unpack(value: unknown, depth: number): unknown {
    if (depth > 100) throw new RangeError("BEC nesting limit exceeded");
    if (typeof value === "bigint" && Number.isSafeInteger(Number(value))) return Number(value);
    if (Array.isArray(value)) return value.map(item => this.unpack(item, depth + 1));
    if (value instanceof Map) {
      const result = new Map();
      for (const [key, item] of value) result.set(key, this.unpack(item, depth + 1));
      return result;
    }
    if (!isRecord(value)) return value;
    if (!Object.hasOwn(value, "__bec_codec__")) {
      return Object.fromEntries(
        Object.entries(value).map(([key, item]) => [key, this.unpack(item, depth + 1)])
      );
    }

    const wrapper = value.__bec_codec__;
    if (Object.keys(value).length !== 1 || !isRecord(wrapper)) {
      throw new TypeError("Invalid BEC codec wrapper");
    }
    const { encoder_name, type_name, data } = wrapper;
    if (
      typeof encoder_name !== "string" ||
      !encoder_name ||
      typeof type_name !== "string" ||
      !type_name ||
      !Object.hasOwn(wrapper, "data")
    ) {
      throw new TypeError("Invalid BEC codec header");
    }
    const codec = this.codecs.get(encoder_name);
    if (!codec) return value;
    return codec.decode(type_name, this.unpack(data, depth + 1));
  }

  encode(value: unknown, depth = 0): unknown {
    if (depth > 100) throw new RangeError("BEC nesting limit exceeded");
    if (typeof value === "bigint" && (value < -(1n << 63n) || value >= 1n << 64n)) {
      throw new RangeError("Integer outside MessagePack range");
    }
    for (const [encoder_name, codec] of this.codecs) {
      const encoded = codec.encode?.(value, depth === 0);
      if (encoded) {
        const { type_name, data } = encoded;
        return { __bec_codec__: { encoder_name, type_name, data: this.encode(data, depth + 1) } };
      }
    }
    if (Array.isArray(value)) {
      const result: unknown[] = [];
      for (let i = 0; i < value.length; i++) {
        if (!Object.hasOwn(value, i)) throw new TypeError("Cannot encode a sparse array");
        result.push(this.encode(value[i], depth + 1));
      }
      return result;
    }
    // With useBigInt64, the MessagePack encoder otherwise writes these as floats.
    if (
      typeof value === "number" &&
      Number.isSafeInteger(value) &&
      (value < -0x80000000 || value > 0xffffffff)
    )
      return BigInt(value);
    if (value instanceof Map) {
      const result = new Map<string | Uint8Array, unknown>();
      for (const [key, item] of value) {
        if (typeof key !== "string" && !(key instanceof Uint8Array))
          throw new TypeError("Expected a text or binary map key");
        if (item !== undefined) result.set(key, this.encode(item, depth + 1));
      }
      return result;
    }
    if (isRecord(value)) {
      return Object.fromEntries(
        Object.entries(value)
          .filter(([, v]) => v !== undefined)
          .map(([k, v]) => [k, this.encode(v, depth + 1)])
      );
    }
    return value;
  }
}
