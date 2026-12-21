import { arrayOf, isRecord } from "./validation";
import type { Codec } from "./serialization_registry";

/** NumPy's dtype descriptor, dimensions and unmodified binary element storage. */
export class NDArray {
  constructor(
    readonly dtype: string,
    readonly shape: number[],
    readonly data: Uint8Array
  ) {
    if (!arrayOf(shape, n => typeof n === "number" && Number.isSafeInteger(n) && n >= 0)) {
      throw new TypeError("Invalid ndarray shape");
    }
    // Arrays preserve raw bytes, including extended precision on platforms that support it.
    const code = typeof dtype === "string" ? dtype.replace(/^[<>=|]/, "") : "";
    if (
      (!scalarNames.has(code) && code !== "f16" && code !== "c32") ||
      !(data instanceof Uint8Array)
    ) {
      throw new TypeError("Unsupported ndarray dtype");
    }
    const size = shape.reduce((count, n) => count * n, Number(code.slice(1)));
    if (size !== data.byteLength) throw new TypeError("Invalid ndarray byte length");
  }
}

const utf8 = new TextEncoder();
const text = new TextDecoder("utf-8", { fatal: true });

function numpyMap(entries: [string, unknown][]) {
  return new Map(entries.map(([key, value]) => [utf8.encode(key), value]));
}

// Only NumPy's internal field names are UTF-8 encoded binary keys.
function numpyFields(data: unknown): unknown {
  if (!(data instanceof Map)) return data;
  return Object.fromEntries(
    Array.from(data, ([key, value]) => {
      if (!(key instanceof Uint8Array)) throw new TypeError("Invalid NumPy key");
      return [text.decode(key), value];
    })
  );
}

export const numpyCodec: Codec = {
  decode(_typeName, data) {
    data = numpyFields(data);
    if (
      !isRecord(data) ||
      data.nd !== true ||
      !(data.kind instanceof Uint8Array) ||
      data.kind.length
    ) {
      throw new TypeError("Unsupported ndarray format");
    }
    if (
      typeof data.type !== "string" ||
      !Array.isArray(data.shape) ||
      !(data.data instanceof Uint8Array)
    ) {
      throw new TypeError("Invalid ndarray fields");
    }
    return new NDArray(data.type, data.shape, data.data);
  },
  encode(value) {
    if (!(value instanceof NDArray)) return;
    const data = numpyMap([
      ["nd", true],
      ["type", value.dtype],
      ["kind", new Uint8Array()],
      ["shape", value.shape],
      ["data", value.data],
    ]);
    return { type_name: "ndarray", data };
  },
};

/** A complex NumPy value, retaining the precision of each component. */
export class Complex {
  constructor(
    readonly real: number,
    readonly imag: number,
    readonly bits: 64 | 128 = 128
  ) {}
}

const scalarNames = new Map([
  ["b1", "bool"],
  ["i1", "int8"],
  ["i2", "int16"],
  ["i4", "int32"],
  ["i8", "int64"],
  ["u1", "uint8"],
  ["u2", "uint16"],
  ["u4", "uint32"],
  ["u8", "uint64"],
  ["f2", "float16"],
  ["f4", "float32"],
  ["f8", "float64"],
  ["c8", "complex64"],
  ["c16", "complex128"],
]);

// DataView.getFloat16 is unavailable on older supported runtimes.
function float16(bits: number): number {
  const sign = bits & 0x8000 ? -1 : 1;
  const exponent = (bits >> 10) & 31;
  const fraction = bits & 1023;
  if (exponent === 31) return fraction ? NaN : sign * Infinity;
  if (exponent === 0) return sign * fraction * 2 ** -24;
  return sign * (1 + fraction / 1024) * 2 ** (exponent - 15);
}

/** Supply an explicit dtype and binary storage when writing a NumPy scalar. */
export class NumpyScalar {
  readonly typeName: string;

  constructor(
    readonly dtype: string,
    readonly data: Uint8Array
  ) {
    const typeName = scalarNames.get(dtype.slice(1));
    if (
      !typeName ||
      !/^[<>|]/.test(dtype) ||
      !(data instanceof Uint8Array) ||
      data.byteLength !== Number(dtype.slice(2)) ||
      (dtype[0] === "|" && data.byteLength !== 1)
    ) {
      throw new TypeError("Invalid NumPy scalar dtype or length");
    }
    this.typeName = typeName;
  }

  get value(): boolean | number | bigint | Complex {
    const view = new DataView(this.data.buffer, this.data.byteOffset, this.data.byteLength);
    const le = this.dtype[0] === "<";
    switch (this.dtype.slice(1)) {
      case "b1":
        return Boolean(view.getUint8(0));
      case "i1":
        return view.getInt8(0);
      case "u1":
        return view.getUint8(0);
      case "i2":
        return view.getInt16(0, le);
      case "u2":
        return view.getUint16(0, le);
      case "i4":
        return view.getInt32(0, le);
      case "u4":
        return view.getUint32(0, le);
      case "i8":
      case "u8": {
        const n = this.dtype[1] === "i" ? view.getBigInt64(0, le) : view.getBigUint64(0, le);
        return Number.isSafeInteger(Number(n)) ? Number(n) : n;
      }
      case "f2":
        return float16(view.getUint16(0, le));
      case "f4":
        return view.getFloat32(0, le);
      case "f8":
        return view.getFloat64(0, le);
      case "c8":
        return new Complex(view.getFloat32(0, le), view.getFloat32(4, le), 64);
      case "c16":
        return new Complex(view.getFloat64(0, le), view.getFloat64(8, le));
      default:
        throw new TypeError("Unsupported NumPy scalar");
    }
  }
}

function scalarData(scalar: NumpyScalar) {
  return {
    type_name: scalar.typeName,
    data: numpyMap([
      ["nd", false],
      ["type", scalar.dtype],
      ["data", scalar.data],
    ]),
  };
}

function readScalar(data: unknown, boolean: boolean) {
  data = numpyFields(data);
  if (
    !isRecord(data) ||
    data.nd !== false ||
    typeof data.type !== "string" ||
    !(data.data instanceof Uint8Array) ||
    (data.type[1] === "b") !== boolean
  ) {
    throw new TypeError("Invalid NumPy scalar");
  }
  return new NumpyScalar(data.type, data.data).value;
}

export const boolCodec: Codec = {
  decode: (_, data) => readScalar(data, true),
  encode(value) {
    if (value instanceof NumpyScalar && value.typeName === "bool") return scalarData(value);
  },
};

export const scalarCodec: Codec = {
  decode: (_, data) => readScalar(data, false),
  encode(value) {
    if (value instanceof NumpyScalar && value.typeName !== "bool") return scalarData(value);
    if (value instanceof Complex) {
      const bytes = new Uint8Array(value.bits / 8);
      const view = new DataView(bytes.buffer);
      if (value.bits === 64) {
        view.setFloat32(0, value.real, true);
        view.setFloat32(4, value.imag, true);
      } else {
        view.setFloat64(0, value.real, true);
        view.setFloat64(8, value.imag, true);
      }
      return scalarData(new NumpyScalar(`<c${bytes.length}`, bytes));
    }
  },
};
