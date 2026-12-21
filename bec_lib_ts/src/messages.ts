/** Plain BEC messages and their runtime type guards. */
import { NDArray } from "./numpy";
import {
  arrayOf,
  defineMessage,
  defineModel,
  hasOnlyKeys,
  isDictionary,
  isRecord,
  oneOf,
  recordOf,
} from "./validation";
import type { Dictionary, Fields, Message, MessageDefinition } from "./validation";

export type { Fields } from "./validation";

export const BECStatus = { RUNNING: 2, BUSY: 1, IDLE: 0, ERROR: -1 } as const;
export type BECStatus = (typeof BECStatus)[keyof typeof BECStatus];

export function isBECStatus(value: unknown): value is BECStatus {
  return Object.values(BECStatus).some(status => status === value);
}

// Pydantic flattens a request inside RequestBlock. A restart instead carries a BEC message.
export interface ScanQueueRequest extends Fields {
  scan_type: string;
  parameter: Dictionary;
  metadata?: Dictionary;
  queue?: string;
  allow_restart?: boolean;
}
export const ScanQueueRequest = defineModel<ScanQueueRequest>(
  data =>
    typeof data.scan_type === "string" &&
    isDictionary(data.parameter) &&
    (data.metadata === undefined || isDictionary(data.metadata)) &&
    (data.queue === undefined || typeof data.queue === "string") &&
    (data.allow_restart === undefined || typeof data.allow_restart === "boolean")
);

const priorities = ["monitored", "baseline", "async", "continuous", "on_request"] as const;
type ReadoutPriority = Partial<Record<(typeof priorities)[number], string[]>>;

function isReadoutPriority(value: unknown): value is ReadoutPriority {
  return (
    hasOnlyKeys(value, priorities) &&
    Object.values(value).every(devices => arrayOf(devices, name => typeof name === "string"))
  );
}

export interface RequestBlock extends Fields {
  msg: ScanQueueRequest;
  RID: string;
  readout_priority: ReadoutPriority;
  is_scan: boolean;
  scan_number: number | null;
  scan_id: string | null;
  report_instructions?: Dictionary[] | null;
  owned_device_locks?: string[];
  pending_device_locks?: string[];
}
export const RequestBlock = defineModel<RequestBlock>(
  data =>
    ScanQueueRequest.validate(data.msg) &&
    typeof data.RID === "string" &&
    isReadoutPriority(data.readout_priority) &&
    typeof data.is_scan === "boolean" &&
    (Number.isSafeInteger(data.scan_number) || data.scan_number === null) &&
    (typeof data.scan_id === "string" || data.scan_id === null) &&
    (data.report_instructions === undefined ||
      arrayOf(data.report_instructions, isDictionary) ||
      data.report_instructions === null) &&
    (data.owned_device_locks === undefined ||
      arrayOf(data.owned_device_locks, item => typeof item === "string")) &&
    (data.pending_device_locks === undefined ||
      arrayOf(data.pending_device_locks, item => typeof item === "string"))
);

export interface QueueInfoEntry extends Fields {
  queue_id: string;
  scan_id: (string | null)[];
  is_scan: boolean[];
  request_blocks: RequestBlock[];
  scan_number: (number | null)[];
  status: string;
  active_request_block?: RequestBlock | null;
  reason?: "user" | "alarm" | "restart" | null;
}
export const QueueInfoEntry = defineModel<QueueInfoEntry>(
  data =>
    typeof data.queue_id === "string" &&
    arrayOf(data.scan_id, item => typeof item === "string" || item === null) &&
    arrayOf(data.is_scan, item => typeof item === "boolean") &&
    arrayOf(data.request_blocks, RequestBlock.validate) &&
    arrayOf(data.scan_number, item => Number.isSafeInteger(item) || item === null) &&
    typeof data.status === "string" &&
    (data.active_request_block === undefined ||
      RequestBlock.validate(data.active_request_block) ||
      data.active_request_block === null) &&
    (data.reason === undefined ||
      oneOf(data.reason, "user", "alarm", "restart") ||
      data.reason === null)
);

export interface ScanQueueLock extends Fields {
  reason: string;
  identifier: string;
  allow_device_instructions?: boolean;
}
export const ScanQueueLock = defineModel<ScanQueueLock>(
  data =>
    typeof data.reason === "string" &&
    typeof data.identifier === "string" &&
    (data.allow_device_instructions === undefined ||
      typeof data.allow_device_instructions === "boolean")
);

export interface ScanQueueStatus extends Fields {
  info: QueueInfoEntry[];
  status: "PAUSED" | "RUNNING" | "LOCKED";
  locks?: ScanQueueLock[];
}
export const ScanQueueStatus = defineModel<ScanQueueStatus>(
  data =>
    arrayOf(data.info, QueueInfoEntry.validate) &&
    oneOf(data.status, "PAUSED", "RUNNING", "LOCKED") &&
    (data.locks === undefined || arrayOf(data.locks, ScanQueueLock.validate))
);

export interface StoredDataInfo extends Fields {
  shape?: number[];
  dtype?: string | null;
}
export const StoredDataInfo = defineModel<StoredDataInfo>(
  data =>
    (data.shape === undefined || arrayOf(data.shape, item => Number.isSafeInteger(item))) &&
    (data.dtype === undefined || typeof data.dtype === "string" || data.dtype === null)
);

export interface ErrorInfo extends Fields {
  id?: string;
  error_message: string;
  compact_error_message: string | null;
  exception_type: string;
  device?: string | string[] | null;
}
export const ErrorInfo = defineModel<ErrorInfo>(
  data =>
    (data.id === undefined || typeof data.id === "string") &&
    typeof data.error_message === "string" &&
    (typeof data.compact_error_message === "string" || data.compact_error_message === null) &&
    typeof data.exception_type === "string" &&
    (data.device === undefined ||
      typeof data.device === "string" ||
      arrayOf(data.device, item => typeof item === "string") ||
      data.device === null)
);

export interface ServiceVersions extends Fields {
  bec_lib: string;
  bec_server: string;
  bec_ipython_client: string;
  bec_widgets: string;
  ophyd_devices: string;
}
export const ServiceVersions = defineModel<ServiceVersions>(
  data =>
    typeof data.bec_lib === "string" &&
    typeof data.bec_server === "string" &&
    typeof data.bec_ipython_client === "string" &&
    typeof data.bec_widgets === "string" &&
    typeof data.ophyd_devices === "string"
);

export interface ServiceInfo extends Fields {
  user: string;
  hostname: string;
  timestamp?: number;
  versions?: ServiceVersions;
}
export const ServiceInfo = defineModel<ServiceInfo>(
  data =>
    typeof data.user === "string" &&
    typeof data.hostname === "string" &&
    (data.timestamp === undefined || typeof data.timestamp === "number") &&
    (data.versions === undefined || ServiceVersions.validate(data.versions))
);

export interface BeamlineStateConfig extends Fields {
  name: string;
  state_type: string;
  parameters?: Dictionary;
}
export const BeamlineStateConfig = defineModel<BeamlineStateConfig>(
  data =>
    typeof data.name === "string" &&
    typeof data.state_type === "string" &&
    (data.parameters === undefined || isDictionary(data.parameters))
);

export interface MessagingServiceScopeConfig extends Fields {
  enabled: boolean;
  default?: string | string[] | null;
}
export const MessagingServiceScopeConfig = defineModel<MessagingServiceScopeConfig>(
  data =>
    typeof data.enabled === "boolean" &&
    (data.default === undefined ||
      typeof data.default === "string" ||
      arrayOf(data.default, item => typeof item === "string") ||
      data.default === null)
);

export interface MessagingConfig extends Fields {
  signal: MessagingServiceScopeConfig;
  teams: MessagingServiceScopeConfig;
  scilog: MessagingServiceScopeConfig;
}
export const MessagingConfig = defineModel<MessagingConfig>(
  data =>
    MessagingServiceScopeConfig.validate(data.signal) &&
    MessagingServiceScopeConfig.validate(data.teams) &&
    MessagingServiceScopeConfig.validate(data.scilog)
);

export interface SignalServiceInfo extends Fields {
  id: string;
  scope: string;
  enabled: boolean;
  name?: string | null;
  service_type: "signal";
  group_id?: string | null;
  group_link?: string | null;
}
export const SignalServiceInfo = defineModel<SignalServiceInfo>(
  data =>
    typeof data.id === "string" &&
    typeof data.scope === "string" &&
    typeof data.enabled === "boolean" &&
    (data.name === undefined || typeof data.name === "string" || data.name === null) &&
    data.service_type === "signal" &&
    (data.group_id === undefined || typeof data.group_id === "string" || data.group_id === null) &&
    (data.group_link === undefined ||
      typeof data.group_link === "string" ||
      data.group_link === null)
);

export interface SciLogServiceInfo extends Fields {
  id: string;
  scope: string;
  enabled: boolean;
  name?: string | null;
  service_type: "scilog";
  logbook_id: string;
}
export const SciLogServiceInfo = defineModel<SciLogServiceInfo>(
  data =>
    typeof data.id === "string" &&
    typeof data.scope === "string" &&
    typeof data.enabled === "boolean" &&
    (data.name === undefined || typeof data.name === "string" || data.name === null) &&
    data.service_type === "scilog" &&
    typeof data.logbook_id === "string"
);

export interface TeamsServiceInfo extends Fields {
  id: string;
  scope: string;
  enabled: boolean;
  name?: string | null;
  service_type: "teams";
  workflow_webhook_url: string;
}
export const TeamsServiceInfo = defineModel<TeamsServiceInfo>(
  data =>
    typeof data.id === "string" &&
    typeof data.scope === "string" &&
    typeof data.enabled === "boolean" &&
    (data.name === undefined || typeof data.name === "string" || data.name === null) &&
    data.service_type === "teams" &&
    typeof data.workflow_webhook_url === "string"
);

type MessagingService = SignalServiceInfo | SciLogServiceInfo | TeamsServiceInfo;

function isMessagingService(value: unknown): value is MessagingService {
  return (
    SignalServiceInfo.validate(value) ||
    SciLogServiceInfo.validate(value) ||
    TeamsServiceInfo.validate(value)
  );
}

export interface ROIAnalysisConfig extends Fields {
  available_operations: string[];
  waveform_results: string[];
  scalar_results: string[];
}
export const ROIAnalysisConfig = defineModel<ROIAnalysisConfig>(
  data =>
    arrayOf(data.available_operations, item => typeof item === "string") &&
    arrayOf(data.waveform_results, item => typeof item === "string") &&
    arrayOf(data.scalar_results, item => typeof item === "string")
);

export interface RectROIConfig extends Fields {
  type?: "rect";
  x: number;
  y: number;
  width: number;
  height: number;
}
export const RectROIConfig = defineModel<RectROIConfig>(
  data =>
    (data.type === undefined || data.type === "rect") &&
    hasOnlyKeys(data, ["type", "x", "y", "width", "height"]) &&
    Number.isSafeInteger(data.x) &&
    Number.isSafeInteger(data.y) &&
    Number.isSafeInteger(data.width) &&
    Number.isSafeInteger(data.height)
);

function positive(value: unknown): boolean {
  return typeof value === "number" && Number.isFinite(value) && value > 0;
}

function validRotatedBox(data: Fields): boolean {
  return (
    hasOnlyKeys(data, ["type", "x", "y", "width", "height", "angle"]) &&
    Number.isFinite(data.x) &&
    Number.isFinite(data.y) &&
    positive(data.width) &&
    positive(data.height) &&
    Number.isFinite(data.angle)
  );
}

export interface RotatedRectROIConfig extends Fields {
  type: "rotated_rect";
  x: number;
  y: number;
  width: number;
  height: number;
  angle: number;
}
export const RotatedRectROIConfig = defineModel<RotatedRectROIConfig>(
  data => data.type === "rotated_rect" && validRotatedBox(data)
);

export interface CircleROIConfig extends Fields {
  type: "circle";
  x: number;
  y: number;
  radius: number;
}
export const CircleROIConfig = defineModel<CircleROIConfig>(
  data =>
    data.type === "circle" &&
    hasOnlyKeys(data, ["type", "x", "y", "radius"]) &&
    Number.isFinite(data.x) &&
    Number.isFinite(data.y) &&
    positive(data.radius)
);

export interface EllipseROIConfig extends Fields {
  type: "ellipse";
  x: number;
  y: number;
  width: number;
  height: number;
  angle: number;
}
export const EllipseROIConfig = defineModel<EllipseROIConfig>(
  data => data.type === "ellipse" && validRotatedBox(data)
);

function validMask(mask: unknown): boolean {
  if (!Array.isArray(mask) || !Array.isArray(mask[0]) || mask[0].length === 0) return false;
  const width = mask[0].length;
  return arrayOf(
    mask,
    row =>
      Array.isArray(row) &&
      row.length === width &&
      arrayOf(row, pixel => typeof pixel === "boolean")
  );
}

export interface PixelMapROIConfig extends Fields {
  type: "pixelmap";
  mask: boolean[][];
}
export const PixelMapROIConfig = defineModel<PixelMapROIConfig>(
  data => data.type === "pixelmap" && hasOnlyKeys(data, ["type", "mask"]) && validMask(data.mask)
);

function validVertices(vertices: unknown): boolean {
  if (!Array.isArray(vertices) || vertices.length < 3) return false;
  const distinct = new Set<string>();
  for (const point of vertices) {
    if (
      !Array.isArray(point) ||
      point.length !== 2 ||
      !Number.isFinite(point[0]) ||
      !Number.isFinite(point[1])
    )
      return false;
    if (distinct.size < 3) distinct.add(point.join(","));
  }
  return distinct.size >= 3;
}

export interface CustomAnchorROIConfig extends Fields {
  type: "custom_anchor";
  vertices: [number, number][];
}
export const CustomAnchorROIConfig = defineModel<CustomAnchorROIConfig>(
  data =>
    data.type === "custom_anchor" &&
    hasOnlyKeys(data, ["type", "vertices"]) &&
    validVertices(data.vertices)
);

const requestInputKeys = ["arg_bundle", "inputs", "kwargs"] as const;

export interface ScanStatusMessage extends Message {
  msg_type: "scan_status";
  scan_id: string | null;
  status: "open" | "paused" | "aborted" | "halted" | "closed" | "user_completed";
  reason?: "user" | "alarm" | null;
  scan_number?: number | null;
  session_id?: string | null;
  num_points?: number | null;
  num_monitored_readouts?: number | null;
  scan_name?: string | null;
  scan_type?: "step" | "fly" | "software_triggered" | "hardware_triggered" | null;
  dataset_number?: number | null;
  scan_report_devices?: string[] | null;
  user_metadata?: Dictionary | null;
  readout_priority?: ReadoutPriority | null;
  scan_parameters?: Fields;
  request_inputs?: Partial<Record<(typeof requestInputKeys)[number], unknown>>;
  info: Dictionary;
  timestamp?: number;
}
export const ScanStatusMessage = defineMessage<ScanStatusMessage>(
  "ScanStatusMessage",
  "scan_status",
  data =>
    (data.scan_id === null || typeof data.scan_id === "string") &&
    oneOf(data.status, "open", "paused", "aborted", "halted", "closed", "user_completed") &&
    (data.reason === undefined || oneOf(data.reason, "user", "alarm") || data.reason === null) &&
    (data.scan_number === undefined ||
      Number.isSafeInteger(data.scan_number) ||
      data.scan_number === null) &&
    (data.session_id === undefined ||
      typeof data.session_id === "string" ||
      data.session_id === null) &&
    (data.num_points === undefined ||
      Number.isSafeInteger(data.num_points) ||
      data.num_points === null) &&
    (data.num_monitored_readouts === undefined ||
      Number.isSafeInteger(data.num_monitored_readouts) ||
      data.num_monitored_readouts === null) &&
    (data.scan_name === undefined ||
      typeof data.scan_name === "string" ||
      data.scan_name === null) &&
    (data.scan_type === undefined ||
      oneOf(data.scan_type, "step", "fly", "software_triggered", "hardware_triggered") ||
      data.scan_type === null) &&
    (data.dataset_number === undefined ||
      Number.isSafeInteger(data.dataset_number) ||
      data.dataset_number === null) &&
    (data.scan_report_devices === undefined ||
      arrayOf(data.scan_report_devices, item => typeof item === "string") ||
      data.scan_report_devices === null) &&
    (data.user_metadata === undefined ||
      isDictionary(data.user_metadata) ||
      data.user_metadata === null) &&
    (data.readout_priority === undefined ||
      isReadoutPriority(data.readout_priority) ||
      data.readout_priority === null) &&
    (data.scan_parameters === undefined || isRecord(data.scan_parameters)) &&
    (data.request_inputs === undefined || hasOnlyKeys(data.request_inputs, requestInputKeys)) &&
    isDictionary(data.info) &&
    (data.timestamp === undefined || typeof data.timestamp === "number")
);

export interface ScanQueueStatusMessage extends Message {
  msg_type: "scan_queue_status";
  queue: Record<string, ScanQueueStatus>;
}
export const ScanQueueStatusMessage = defineMessage<ScanQueueStatusMessage>(
  "ScanQueueStatusMessage",
  "scan_queue_status",
  data =>
    isRecord(data.queue) &&
    Object.hasOwn(data.queue, "primary") &&
    recordOf(data.queue, ScanQueueStatus.validate)
);

export interface ProgressMessage extends Message {
  msg_type: "progress_message";
  value: number;
  max_value: number;
  done: boolean;
}
export const ProgressMessage = defineMessage<ProgressMessage>(
  "ProgressMessage",
  "progress_message",
  data =>
    typeof data.value === "number" &&
    typeof data.max_value === "number" &&
    typeof data.done === "boolean"
);

export interface VariableMessage extends Message {
  msg_type: "var_message";
  value: unknown;
}
export const VariableMessage = defineMessage<VariableMessage>(
  "VariableMessage",
  "var_message",
  data => data.value !== undefined
);

export interface ClientRestartMessage extends Message {
  msg_type: "client_restart";
  reason: string;
}
export const ClientRestartMessage = defineMessage<ClientRestartMessage>(
  "ClientRestartMessage",
  "client_restart",
  data => typeof data.reason === "string"
);

export interface BundleMessage extends Message {
  msg_type: "bundle_message";
  messages: BECMessage[];
}
export const BundleMessage = defineMessage<BundleMessage>("BundleMessage", "bundle_message", data =>
  arrayOf(data.messages, isMessage)
);

export interface ScanMessage extends Message {
  msg_type: "scan_message";
  point_id: number;
  scan_id: string;
  data: Dictionary;
}
export const ScanMessage = defineMessage<ScanMessage>(
  "ScanMessage",
  "scan_message",
  data =>
    Number.isSafeInteger(data.point_id) &&
    typeof data.scan_id === "string" &&
    isDictionary(data.data)
);

export interface DeviceAsyncUpdate extends Fields {
  type: "add" | "add_slice" | "replace";
  max_shape?: (number | null)[] | null;
  index?: number | null;
}

function validMaxShape(shape: unknown): shape is (number | null)[] {
  if (!Array.isArray(shape)) return false;
  let bounded = false;
  for (const dimension of shape) {
    if (dimension === null) {
      if (bounded) return false;
    } else {
      if (!Number.isSafeInteger(dimension) || dimension <= 0) return false;
      bounded = true;
    }
  }
  return bounded || shape.length <= 2;
}

export const DeviceAsyncUpdate = defineModel<DeviceAsyncUpdate>(data => {
  const { type, max_shape: shape, index } = data;
  if (index != null && !Number.isSafeInteger(index)) return false;
  if (shape == null) return type === "replace";
  if (!validMaxShape(shape)) return false;
  if (type === "replace") return true;
  if (type === "add") return shape.length > 0;
  return (
    type === "add_slice" &&
    shape.length === 2 &&
    typeof index === "number" &&
    index >= 0 &&
    (shape[0] === null || index < shape[0])
  );
});

export interface DeviceMessage extends Message {
  msg_type: "device_message";
  signals: Record<string, { value?: unknown; timestamp?: unknown }>;
}
export const DeviceMessage = defineMessage<DeviceMessage>(
  "DeviceMessage",
  "device_message",
  data => {
    if (!recordOf(data.signals, signal => hasOnlyKeys(signal, ["value", "timestamp"])))
      return false;
    const { metadata } = data;
    const update =
      metadata instanceof Map
        ? metadata.get("async_update")
        : isRecord(metadata)
          ? metadata.async_update
          : undefined;
    return update === undefined || DeviceAsyncUpdate.validate(update);
  }
);

export interface DeviceReqStatusMessage extends Message {
  msg_type: "device_req_status_message";
  device: string;
  success: boolean;
  request_id: string;
}
export const DeviceReqStatusMessage = defineMessage<DeviceReqStatusMessage>(
  "DeviceReqStatusMessage",
  "device_req_status_message",
  data =>
    typeof data.device === "string" &&
    typeof data.success === "boolean" &&
    typeof data.request_id === "string"
);

export interface ScanHistoryMessage extends Message {
  msg_type: "scan_history_message";
  scan_id: string;
  scan_number: number;
  dataset_number: number;
  file_path: string;
  exit_status: "closed" | "aborted" | "halted" | "user_completed";
  reason?: "user" | "alarm" | null;
  start_time: number;
  end_time: number;
  scan_name: string;
  num_points?: number | null;
  num_monitored_readouts?: number | null;
  request_inputs?: Dictionary | null;
  stored_data_info?: Record<string, Record<string, StoredDataInfo>> | null;
}
export const ScanHistoryMessage = defineMessage<ScanHistoryMessage>(
  "ScanHistoryMessage",
  "scan_history_message",
  data =>
    typeof data.scan_id === "string" &&
    Number.isSafeInteger(data.scan_number) &&
    Number.isSafeInteger(data.dataset_number) &&
    typeof data.file_path === "string" &&
    oneOf(data.exit_status, "closed", "aborted", "halted", "user_completed") &&
    (data.reason === undefined || oneOf(data.reason, "user", "alarm") || data.reason === null) &&
    typeof data.start_time === "number" &&
    typeof data.end_time === "number" &&
    typeof data.scan_name === "string" &&
    (data.num_points === undefined ||
      Number.isSafeInteger(data.num_points) ||
      data.num_points === null) &&
    (data.num_monitored_readouts === undefined ||
      Number.isSafeInteger(data.num_monitored_readouts) ||
      data.num_monitored_readouts === null) &&
    (data.request_inputs === undefined ||
      isDictionary(data.request_inputs) ||
      data.request_inputs === null) &&
    (data.stored_data_info === undefined ||
      recordOf(data.stored_data_info, item => recordOf(item, StoredDataInfo.validate)) ||
      data.stored_data_info === null)
);

export interface ScanQueueHistoryMessage extends Message {
  msg_type: "queue_history";
  status: string;
  queue_id: string;
  info: QueueInfoEntry;
  queue?: string;
}
export const ScanQueueHistoryMessage = defineMessage<ScanQueueHistoryMessage>(
  "ScanQueueHistoryMessage",
  "queue_history",
  data =>
    typeof data.status === "string" &&
    typeof data.queue_id === "string" &&
    QueueInfoEntry.validate(data.info) &&
    (data.queue === undefined || typeof data.queue === "string")
);

export interface ScanQueueMessage extends Message, ScanQueueRequest {
  msg_type: "scan_queue_message";
  metadata: Dictionary;
}
export const ScanQueueMessage = defineMessage<ScanQueueMessage>(
  "ScanQueueMessage",
  "scan_queue_message",
  ScanQueueRequest.validate
);

export interface ScanHookMessage extends Message {
  msg_type: "scan_hook";
  scan_id: string;
  hook: string | null;
  status?: "running" | "completed" | "interrupted" | "error";
  instructions?: DeviceInstructionMessage[];
  timestamp?: number;
  waiting?: boolean;
  wait_started_at?: number | null;
  hook_started_at?: number | null;
}
export const ScanHookMessage = defineMessage<ScanHookMessage>(
  "ScanHookMessage",
  "scan_hook",
  data =>
    typeof data.scan_id === "string" &&
    (typeof data.hook === "string" || data.hook === null) &&
    (data.status === undefined ||
      oneOf(data.status, "running", "completed", "interrupted", "error")) &&
    (data.instructions === undefined ||
      arrayOf(data.instructions, DeviceInstructionMessage.validate)) &&
    (data.timestamp === undefined || typeof data.timestamp === "number") &&
    (data.waiting === undefined || typeof data.waiting === "boolean") &&
    (data.wait_started_at === undefined ||
      typeof data.wait_started_at === "number" ||
      data.wait_started_at === null) &&
    (data.hook_started_at === undefined ||
      typeof data.hook_started_at === "number" ||
      data.hook_started_at === null)
);

export interface DeviceInstructionMessage extends Message {
  msg_type: "device_instruction";
  device: string | string[] | null;
  action:
    | "rpc"
    | "set"
    | "read"
    | "kickoff"
    | "complete"
    | "trigger"
    | "stage"
    | "unstage"
    | "pre_scan"
    | "wait"
    | "scan_report_instruction"
    | "open_scan"
    | "baseline_reading"
    | "close_scan"
    | "publish_data_as_read"
    | "broadcast_scan_device_info";
  parameter: Dictionary;
}
export const DeviceInstructionMessage = defineMessage<DeviceInstructionMessage>(
  "DeviceInstructionMessage",
  "device_instruction",
  data =>
    (typeof data.device === "string" ||
      arrayOf(data.device, item => typeof item === "string") ||
      data.device === null) &&
    oneOf(
      data.action,
      "rpc",
      "set",
      "read",
      "kickoff",
      "complete",
      "trigger",
      "stage",
      "unstage",
      "pre_scan",
      "wait",
      "scan_report_instruction",
      "open_scan",
      "baseline_reading",
      "close_scan",
      "publish_data_as_read",
      "broadcast_scan_device_info"
    ) &&
    isDictionary(data.parameter)
);

export interface RequestResponseMessage extends Message {
  msg_type: "request_response";
  accepted: boolean;
  message?: string | Dictionary | null;
}
export const RequestResponseMessage = defineMessage<RequestResponseMessage>(
  "RequestResponseMessage",
  "request_response",
  data =>
    typeof data.accepted === "boolean" &&
    (data.message === undefined ||
      typeof data.message === "string" ||
      isDictionary(data.message) ||
      data.message === null)
);

export interface ClientInfoMessage extends Message {
  msg_type: "client_info";
  message: string;
  show_asap?: boolean;
  RID?: string | null;
  source?:
    | "bec_ipython_client"
    | "scan_server"
    | "device_server"
    | "scan_bundler"
    | "file_writer"
    | "scihub"
    | "dap"
    | null;
  scope?: string | null;
  severity?: number;
  expire?: number;
}
export const ClientInfoMessage = defineMessage<ClientInfoMessage>(
  "ClientInfoMessage",
  "client_info",
  data =>
    typeof data.message === "string" &&
    (data.show_asap === undefined || typeof data.show_asap === "boolean") &&
    (data.RID === undefined || typeof data.RID === "string" || data.RID === null) &&
    (data.source === undefined ||
      oneOf(
        data.source,
        "bec_ipython_client",
        "scan_server",
        "device_server",
        "scan_bundler",
        "file_writer",
        "scihub",
        "dap",
        null
      )) &&
    (data.scope === undefined || typeof data.scope === "string" || data.scope === null) &&
    (data.severity === undefined || Number.isSafeInteger(data.severity)) &&
    (data.expire === undefined || typeof data.expire === "number")
);

export interface AlarmMessage extends Message {
  msg_type: "alarm_message";
  severity: number;
  info: ErrorInfo;
}
export const AlarmMessage = defineMessage<AlarmMessage>(
  "AlarmMessage",
  "alarm_message",
  data => Number.isSafeInteger(data.severity) && ErrorInfo.validate(data.info)
);

export interface LogMessage extends Message {
  msg_type: "log_message";
  log_type:
    | "trace"
    | "debug"
    | "info"
    | "success"
    | "warning"
    | "error"
    | "critical"
    | "console_log"
    | "console_log_error";
  log_msg: Dictionary | string;
}
export const LogMessage = defineMessage<LogMessage>(
  "LogMessage",
  "log_message",
  data =>
    oneOf(
      data.log_type,
      "trace",
      "debug",
      "info",
      "success",
      "warning",
      "error",
      "critical",
      "console_log",
      "console_log_error"
    ) &&
    (isDictionary(data.log_msg) || typeof data.log_msg === "string")
);

export interface StatusMessage extends Message {
  msg_type: "status_message";
  name: string;
  status: BECStatus;
  info: ServiceInfo | Dictionary;
}
export const StatusMessage = defineMessage<StatusMessage>(
  "StatusMessage",
  "status_message",
  data => typeof data.name === "string" && isBECStatus(data.status) && isDictionary(data.info)
);

export interface FileMessage extends Message {
  msg_type: "file_message";
  file_path: string;
  done: boolean;
  successful: boolean;
  is_master_file?: boolean;
  device_name?: string | string[] | null;
  file_type?: string;
  hinted_h5_entries?: Record<string, string> | null;
}
export const FileMessage = defineMessage<FileMessage>(
  "FileMessage",
  "file_message",
  data =>
    typeof data.file_path === "string" &&
    typeof data.done === "boolean" &&
    typeof data.successful === "boolean" &&
    (data.is_master_file === undefined || typeof data.is_master_file === "boolean") &&
    (data.device_name === undefined ||
      typeof data.device_name === "string" ||
      arrayOf(data.device_name, item => typeof item === "string") ||
      data.device_name === null) &&
    (data.file_type === undefined || typeof data.file_type === "string") &&
    (data.hinted_h5_entries === undefined ||
      recordOf(data.hinted_h5_entries, item => typeof item === "string") ||
      data.hinted_h5_entries === null)
);

export interface ScanRestartMessage extends Message {
  msg_type: "scan_restart";
  original_scan_id: string;
  scan_msg: ScanQueueMessage;
}
export const ScanRestartMessage = defineMessage<ScanRestartMessage>(
  "ScanRestartMessage",
  "scan_restart",
  data => typeof data.original_scan_id === "string" && ScanQueueMessage.validate(data.scan_msg)
);

export interface AvailableBeamlineStatesMessage extends Message {
  msg_type: "beamline_state_update_message";
  states: BeamlineStateConfig[];
}
export const AvailableBeamlineStatesMessage = defineMessage<AvailableBeamlineStatesMessage>(
  "AvailableBeamlineStatesMessage",
  "beamline_state_update_message",
  data => arrayOf(data.states, BeamlineStateConfig.validate)
);

export interface AvailableResourceMessage extends Message {
  msg_type: "available_resource_message";
  resource: Dictionary | Dictionary[];
}
export const AvailableResourceMessage = defineMessage<AvailableResourceMessage>(
  "AvailableResourceMessage",
  "available_resource_message",
  data => isDictionary(data.resource) || arrayOf(data.resource, isDictionary)
);

export interface BeamlineStateMessage extends Message {
  msg_type: "beamline_state_message";
  name: string;
  status: "valid" | "invalid" | "warning" | "unknown";
  label: string;
  timestamp?: number;
}
export const BeamlineStateMessage = defineMessage<BeamlineStateMessage>(
  "BeamlineStateMessage",
  "beamline_state_message",
  data =>
    typeof data.name === "string" &&
    oneOf(data.status, "valid", "invalid", "warning", "unknown") &&
    typeof data.label === "string" &&
    (data.timestamp === undefined || typeof data.timestamp === "number")
);

export interface BuiltinActorStateUpdatedNotification extends Message {
  msg_type: "builtin_actor_state_updated_notification";
  actor_name: string;
}
export const BuiltinActorStateUpdatedNotification =
  defineMessage<BuiltinActorStateUpdatedNotification>(
    "BuiltinActorStateUpdatedNotification",
    "builtin_actor_state_updated_notification",
    data => typeof data.actor_name === "string"
  );

export interface DAPRequestMessage extends Message {
  msg_type: "dap_request_message";
  dap_cls: string;
  dap_type: "continuous" | "on_demand";
  config: Dictionary;
}
export const DAPRequestMessage = defineMessage<DAPRequestMessage>(
  "DAPRequestMessage",
  "dap_request_message",
  data =>
    typeof data.dap_cls === "string" &&
    oneOf(data.dap_type, "continuous", "on_demand") &&
    isDictionary(data.config)
);

export interface DAPResponseMessage extends Message {
  msg_type: "dap_response_message";
  success: boolean;
  data?: unknown[] | null;
  error?: string | null;
  dap_request?: BECMessage | null;
}
export const DAPResponseMessage: MessageDefinition<DAPResponseMessage> = defineMessage(
  "DAPResponseMessage",
  "dap_response_message",
  data =>
    typeof data.success === "boolean" &&
    (data.data === undefined || Array.isArray(data.data) || data.data === null) &&
    (data.error === undefined || typeof data.error === "string" || data.error === null) &&
    (data.dap_request === undefined || isMessage(data.dap_request) || data.dap_request === null)
);

export interface DeploymentInfoMessage extends Message {
  msg_type: "deployment_info_message";
  deployment_id: string;
  name: string;
  active_session?: SessionInfoMessage | null;
  messaging_config: MessagingConfig;
  messaging_services?: MessagingService[];
}
export const DeploymentInfoMessage = defineMessage<DeploymentInfoMessage>(
  "DeploymentInfoMessage",
  "deployment_info_message",
  data =>
    typeof data.deployment_id === "string" &&
    typeof data.name === "string" &&
    (data.active_session === undefined ||
      SessionInfoMessage.validate(data.active_session) ||
      data.active_session === null) &&
    MessagingConfig.validate(data.messaging_config) &&
    (data.messaging_services === undefined || arrayOf(data.messaging_services, isMessagingService))
);

export interface DeviceInfoMessage extends Message {
  msg_type: "device_info_message";
  device: string;
  info: Dictionary;
}
export const DeviceInfoMessage = defineMessage<DeviceInfoMessage>(
  "DeviceInfoMessage",
  "device_info_message",
  data => typeof data.device === "string" && isDictionary(data.info)
);

export interface DeviceInitializationProgressMessage extends Message {
  msg_type: "device_initialization_progress_message";
  device: string;
  finished: boolean;
  success: boolean;
  index: number;
  total: number;
}
export const DeviceInitializationProgressMessage =
  defineMessage<DeviceInitializationProgressMessage>(
    "DeviceInitializationProgressMessage",
    "device_initialization_progress_message",
    data =>
      typeof data.device === "string" &&
      typeof data.finished === "boolean" &&
      typeof data.success === "boolean" &&
      Number.isSafeInteger(data.index) &&
      Number.isSafeInteger(data.total)
  );

export interface DevicePreviewMessage extends Message {
  msg_type: "device_preview_message";
  device: string;
  signal: string;
  data: NDArray;
  timestamp?: number;
}
export const DevicePreviewMessage = defineMessage<DevicePreviewMessage>(
  "DevicePreviewMessage",
  "device_preview_message",
  data =>
    typeof data.device === "string" &&
    typeof data.signal === "string" &&
    data.data instanceof NDArray &&
    (data.timestamp === undefined || typeof data.timestamp === "number")
);

export interface FeedbackMessage extends Message {
  msg_type: "feedback_message";
  feedback: string;
  rating: number;
  feedback_type?: "bug_report" | "feature_request" | "general_feedback";
  contact?: string | null;
  realm_id?: string | null;
  deployment_id?: string | null;
  experiment_id?: string | null;
  username?: string;
  versions?: ServiceVersions;
  timestamp?: number;
}
export const FeedbackMessage = defineMessage<FeedbackMessage>(
  "FeedbackMessage",
  "feedback_message",
  data =>
    typeof data.feedback === "string" &&
    oneOf(data.rating, 0, 1, 2, 3, 4, 5) &&
    (data.feedback_type === undefined ||
      oneOf(data.feedback_type, "bug_report", "feature_request", "general_feedback")) &&
    (data.contact === undefined || typeof data.contact === "string" || data.contact === null) &&
    (data.realm_id === undefined || typeof data.realm_id === "string" || data.realm_id === null) &&
    (data.deployment_id === undefined ||
      typeof data.deployment_id === "string" ||
      data.deployment_id === null) &&
    (data.experiment_id === undefined ||
      typeof data.experiment_id === "string" ||
      data.experiment_id === null) &&
    (data.username === undefined || typeof data.username === "string") &&
    (data.versions === undefined || ServiceVersions.validate(data.versions)) &&
    (data.timestamp === undefined || typeof data.timestamp === "number")
);

export interface GUIInstructionMessage extends Message {
  msg_type: "gui_instruction_message";
  action: string;
  parameter: Dictionary;
}
export const GUIInstructionMessage = defineMessage<GUIInstructionMessage>(
  "GUIInstructionMessage",
  "gui_instruction_message",
  data => typeof data.action === "string" && isDictionary(data.parameter)
);

const widgetKeys = [
  "gui_id",
  "name",
  "object_name",
  "widget_class",
  "config",
  "__rpc__",
  "container_proxy",
  "skip_rpc_namespace",
] as const;
type WidgetState = Partial<
  Record<(typeof widgetKeys)[number], string | boolean | Dictionary | null>
>;

export interface GUIRegistryStateMessage extends Message {
  msg_type: "gui_registry_state_message";
  state: Record<string, WidgetState>;
}
export const GUIRegistryStateMessage = defineMessage<GUIRegistryStateMessage>(
  "GUIRegistryStateMessage",
  "gui_registry_state_message",
  data =>
    recordOf(
      data.state,
      item =>
        hasOnlyKeys(item, widgetKeys) &&
        recordOf(
          item,
          item =>
            typeof item === "string" ||
            typeof item === "boolean" ||
            isDictionary(item) ||
            item === null
        )
    )
);

export interface ROIAvailableAnalysisMessage extends Message {
  msg_type: "roi_available_analysis_message";
  device: string;
  signal: string;
  config: ROIAnalysisConfig;
}
export const ROIAvailableAnalysisMessage = defineMessage<ROIAvailableAnalysisMessage>(
  "ROIAvailableAnalysisMessage",
  "roi_available_analysis_message",
  data =>
    typeof data.device === "string" &&
    typeof data.signal === "string" &&
    ROIAnalysisConfig.validate(data.config)
);

export interface ROIConfigurationMessage extends Message {
  msg_type: "roi_configuration_message";
  device: string;
  signal: string;
  name: string;
  active: boolean;
  roi_config:
    | RectROIConfig
    | RotatedRectROIConfig
    | CircleROIConfig
    | EllipseROIConfig
    | PixelMapROIConfig
    | CustomAnchorROIConfig;
  selected_operations: string[];
  block_while_scanning?: boolean;
}
export const ROIConfigurationMessage = defineMessage<ROIConfigurationMessage>(
  "ROIConfigurationMessage",
  "roi_configuration_message",
  data =>
    typeof data.device === "string" &&
    typeof data.signal === "string" &&
    typeof data.name === "string" &&
    typeof data.active === "boolean" &&
    (RectROIConfig.validate(data.roi_config) ||
      RotatedRectROIConfig.validate(data.roi_config) ||
      CircleROIConfig.validate(data.roi_config) ||
      EllipseROIConfig.validate(data.roi_config) ||
      PixelMapROIConfig.validate(data.roi_config) ||
      CustomAnchorROIConfig.validate(data.roi_config)) &&
    arrayOf(data.selected_operations, item => typeof item === "string") &&
    (data.block_while_scanning === undefined || typeof data.block_while_scanning === "boolean")
);

export interface ScanQueueModificationMessage extends Message {
  msg_type: "scan_queue_modification";
  scan_id?: string | string[] | null[] | null;
  request_id?: string | null;
  action:
    | "pause"
    | "deferred_pause"
    | "continue"
    | "abort"
    | "clear"
    | "restart"
    | "halt"
    | "resume"
    | "lock"
    | "release_lock"
    | "user_completed";
  parameter: Dictionary;
  queue?: string;
}
export const ScanQueueModificationMessage = defineMessage<ScanQueueModificationMessage>(
  "ScanQueueModificationMessage",
  "scan_queue_modification",
  data =>
    (data.scan_id === undefined ||
      data.scan_id === null ||
      typeof data.scan_id === "string" ||
      arrayOf(data.scan_id, item => item === null) ||
      arrayOf(data.scan_id, item => typeof item === "string")) &&
    (data.request_id === undefined ||
      typeof data.request_id === "string" ||
      data.request_id === null) &&
    oneOf(
      data.action,
      "pause",
      "deferred_pause",
      "continue",
      "abort",
      "clear",
      "restart",
      "halt",
      "resume",
      "lock",
      "release_lock",
      "user_completed"
    ) &&
    isDictionary(data.parameter) &&
    (data.queue === undefined || typeof data.queue === "string")
);

export interface ScriptExecutionInfoMessage extends Message {
  msg_type: "script_execution_message";
  script_id: string;
  status: "running" | "completed" | "failed" | "aborted";
  current_lines?: number[] | null;
  traceback?: string | null;
}
export const ScriptExecutionInfoMessage = defineMessage<ScriptExecutionInfoMessage>(
  "ScriptExecutionInfoMessage",
  "script_execution_message",
  data =>
    typeof data.script_id === "string" &&
    oneOf(data.status, "running", "completed", "failed", "aborted") &&
    (data.current_lines === undefined ||
      arrayOf(data.current_lines, item => Number.isSafeInteger(item)) ||
      data.current_lines === null) &&
    (data.traceback === undefined || typeof data.traceback === "string" || data.traceback === null)
);

export interface ServiceRequestMessage extends Message {
  msg_type: "service_request_message";
  action: "restart" | "reload_scans";
}
export const ServiceRequestMessage = defineMessage<ServiceRequestMessage>(
  "ServiceRequestMessage",
  "service_request_message",
  data => oneOf(data.action, "restart", "reload_scans")
);

export interface ExperimentInfoMessage extends Message {
  msg_type: "experiment_info_message";
  realm_id: string;
  proposal: string;
  title: string;
  firstname: string;
  lastname: string;
  email: string;
  account: string;
  pi_firstname: string;
  pi_lastname: string;
  pi_email: string;
  pi_account: string;
  eaccount: string;
  pgroup: string;
  abstract: string;
  schedule?: Dictionary[] | null;
  proposal_submitted?: string | null;
  proposal_expire?: string | null;
  proposal_status?: string | null;
  delta_last_schedule?: number | null;
  mainproposal?: string | null;
}
export const ExperimentInfoMessage = defineMessage<ExperimentInfoMessage>(
  "ExperimentInfoMessage",
  "experiment_info_message",
  data =>
    typeof data.realm_id === "string" &&
    typeof data.proposal === "string" &&
    typeof data.title === "string" &&
    typeof data.firstname === "string" &&
    typeof data.lastname === "string" &&
    typeof data.email === "string" &&
    typeof data.account === "string" &&
    typeof data.pi_firstname === "string" &&
    typeof data.pi_lastname === "string" &&
    typeof data.pi_email === "string" &&
    typeof data.pi_account === "string" &&
    typeof data.eaccount === "string" &&
    typeof data.pgroup === "string" &&
    typeof data.abstract === "string" &&
    (data.schedule === undefined ||
      arrayOf(data.schedule, isDictionary) ||
      data.schedule === null) &&
    (data.proposal_submitted === undefined ||
      typeof data.proposal_submitted === "string" ||
      data.proposal_submitted === null) &&
    (data.proposal_expire === undefined ||
      typeof data.proposal_expire === "string" ||
      data.proposal_expire === null) &&
    (data.proposal_status === undefined ||
      typeof data.proposal_status === "string" ||
      data.proposal_status === null) &&
    (data.delta_last_schedule === undefined ||
      Number.isSafeInteger(data.delta_last_schedule) ||
      data.delta_last_schedule === null) &&
    (data.mainproposal === undefined ||
      typeof data.mainproposal === "string" ||
      data.mainproposal === null)
);

export interface SessionInfoMessage extends Message {
  msg_type: "session_info_message";
  name: string;
  experiment?: ExperimentInfoMessage | null;
  messaging_services?: MessagingService[];
}
export const SessionInfoMessage = defineMessage<SessionInfoMessage>(
  "SessionInfoMessage",
  "session_info_message",
  data =>
    typeof data.name === "string" &&
    (data.experiment === undefined ||
      ExperimentInfoMessage.validate(data.experiment) ||
      data.experiment === null) &&
    (data.messaging_services === undefined || arrayOf(data.messaging_services, isMessagingService))
);

export interface ServiceMetricMessage extends Message {
  msg_type: "service_metric_message";
  name: string;
  metrics: Dictionary;
}
export const ServiceMetricMessage = defineMessage<ServiceMetricMessage>(
  "ServiceMetricMessage",
  "service_metric_message",
  data => typeof data.name === "string" && isDictionary(data.metrics)
);

export interface ScanQueueOrderMessage extends Message {
  msg_type: "scan_queue_order";
  scan_id: string;
  action: "move_up" | "move_down" | "move_top" | "move_bottom" | "move_to";
  queue?: string;
  target_position?: number | null;
}
export const ScanQueueOrderMessage = defineMessage<ScanQueueOrderMessage>(
  "ScanQueueOrderMessage",
  "scan_queue_order",
  data =>
    typeof data.scan_id === "string" &&
    oneOf(data.action, "move_up", "move_down", "move_top", "move_bottom", "move_to") &&
    (data.queue === undefined || typeof data.queue === "string") &&
    (data.target_position === undefined ||
      Number.isSafeInteger(data.target_position) ||
      data.target_position === null)
);

const definitions = [
  ScanStatusMessage,
  ScanQueueStatusMessage,
  ProgressMessage,
  VariableMessage,
  ClientRestartMessage,
  BundleMessage,
  ScanMessage,
  DeviceMessage,
  DeviceReqStatusMessage,
  ScanHistoryMessage,
  ScanQueueHistoryMessage,
  ScanQueueMessage,
  ScanHookMessage,
  DeviceInstructionMessage,
  RequestResponseMessage,
  ClientInfoMessage,
  AlarmMessage,
  LogMessage,
  StatusMessage,
  FileMessage,
  ScanRestartMessage,
  AvailableBeamlineStatesMessage,
  AvailableResourceMessage,
  BeamlineStateMessage,
  BuiltinActorStateUpdatedNotification,
  DAPRequestMessage,
  DAPResponseMessage,
  DeploymentInfoMessage,
  DeviceInfoMessage,
  DeviceInitializationProgressMessage,
  DevicePreviewMessage,
  FeedbackMessage,
  GUIInstructionMessage,
  GUIRegistryStateMessage,
  ROIAvailableAnalysisMessage,
  ROIConfigurationMessage,
  ScanQueueModificationMessage,
  ScriptExecutionInfoMessage,
  ServiceRequestMessage,
  ExperimentInfoMessage,
  SessionInfoMessage,
  ServiceMetricMessage,
  ScanQueueOrderMessage,
] as const;

// The runtime registry is also the source of the public discriminated union.
type Definition = (typeof definitions)[number];
export type BECMessage = Definition extends MessageDefinition<infer T> ? T : never;

export const byName: Map<string, Definition> = new Map(definitions.map(def => [def.name, def]));
export const byType: Map<string, Definition> = new Map(definitions.map(def => [def.msg_type, def]));

export function isMessage(value: unknown): value is BECMessage {
  if (!isRecord(value) || typeof value.msg_type !== "string") return false;
  return byType.get(value.msg_type)?.validate(value) ?? false;
}

export function validateMessage(value: unknown): asserts value is BECMessage {
  if (!isMessage(value)) {
    const type = isRecord(value) && typeof value.msg_type === "string" ? value.msg_type : "unknown";
    throw new TypeError("Invalid BEC message: " + type);
  }
}
