import { type BECMessage, byName, byType, isBECStatus, validateMessage } from "./messages";
import { isRecord } from "./validation";
import { numpyCodec, scalarCodec, boolCodec } from "./numpy";
import { type Codec, SerializationRegistry } from "./serialization_registry";

const messages = new WeakSet<object>();

/** Mark a new message embedded in an untyped field such as VariableMessage.value. */
export function asMessage<T extends BECMessage>(message: T): T {
  validateMessage(message);
  messages.add(message);
  return message;
}

// Reusing a literal in a typed field must not change how it encodes elsewhere.
function nestedMessage(message: BECMessage): BECMessage {
  return asMessage({ ...message });
}

const messageCodec: Codec = {
  decode(typeName, data) {
    const definition = byName.get(typeName);
    if (!definition) throw new TypeError(`Unsupported BEC message: ${typeName}`);
    if (!isRecord(data)) throw new TypeError("Invalid BEC message data");
    const message = { ...data, metadata: data.metadata ?? {}, msg_type: definition.msg_type };
    if (!definition.validate(message)) throw new TypeError(`Invalid ${typeName}`);
    return message;
  },
  encode(value, isRoot) {
    if (!isRecord(value) || typeof value.msg_type !== "string") return;
    if (!isRoot && !messages.has(value)) return;
    const definition = byType.get(value.msg_type);
    if (!definition) return;
    if (!definition.validate(value)) throw new TypeError(`Invalid ${definition.name}`);
    const { msg_type, ...data }: Record<string, unknown> = value;
    switch (value.msg_type) {
      case "bundle_message":
        data.messages = value.messages.map(nestedMessage);
        break;
      case "scan_hook":
        data.instructions = value.instructions?.map(nestedMessage);
        break;
      case "scan_restart":
        data.scan_msg = nestedMessage(value.scan_msg);
        break;
      case "dap_response_message":
        if (value.dap_request) data.dap_request = nestedMessage(value.dap_request);
        break;
      case "deployment_info_message":
        if (value.active_session) data.active_session = nestedMessage(value.active_session);
        break;
      case "session_info_message":
        if (value.experiment) data.experiment = nestedMessage(value.experiment);
        break;
    }
    return { type_name: definition.name, data };
  },
};

// Only explicitly marked objects are encoded as Python models.
const modelNames = new WeakMap<object, string>();

/** Explicitly mark a plain object for Pydantic encoding. */
export function pydanticModel<T extends object>(name: string, fields: T): T {
  if (!name || !isRecord(fields)) throw new TypeError("Invalid Pydantic model");
  modelNames.set(fields, name);
  return fields;
}

const modelCodec: Codec = {
  decode(_typeName, data) {
    if (!isRecord(data)) throw new TypeError("Invalid BaseModel data");
    return data;
  },
  encode(value) {
    if (!isRecord(value)) return;
    const type_name = modelNames.get(value);
    if (type_name) return { type_name, data: { ...value } };
  },
};

/** Create an independent set of codecs for a client or plugin. */
export function createRegistry(): SerializationRegistry {
  const registry = new SerializationRegistry();
  registry.register("BaseModel", modelCodec);
  registry.register("BECMessage", messageCodec);
  registry.register("ndarray", numpyCodec);
  registry.register("number", scalarCodec);
  registry.register("bool", boolCodec);
  registry.register("bool_", boolCodec);
  registry.register("Enum", {
    decode(typeName, data) {
      if (typeName === "BECStatus" && !isBECStatus(data)) throw new TypeError("Invalid BECStatus");
      return data;
    },
  });
  registry.register("set", {
    decode(_typeName, data) {
      if (!Array.isArray(data)) throw new TypeError("Invalid set");
      return new Set(data);
    },
    encode(value) {
      if (value instanceof Set) return { type_name: "set", data: [...value] };
    },
  });
  return registry;
}
