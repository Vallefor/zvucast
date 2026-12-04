// Types mirror Rust structs in controller/registry (snake_case as in serde).

import type { DeviceVolume } from './nodesView'
import type { ChanSel, ChannelMap, ZoneSource } from './zoneMap'

export type { DeviceVolume } from './nodesView'
export type { ChanSel, ChannelMap, ZoneSource } from './zoneMap'

export interface RoleTx {
  state: string
  rms_l: number
  rms_r: number
}

export interface RoleRx {
  state: string
  dropped: number
  queue_ms: number
}

export interface Telemetry {
  tx: RoleTx | null
  rx: RoleRx | null
  ptp_offset_ns: number
  uptime_s: number
  capture_volume?: number | null
  playback_volume?: number | null
  device_volumes?: DeviceVolume[]
}

export interface InputView {
  id: string
  device_key: string
  device_name: string
  index: number
  name: string
  enabled: boolean
  /** `l` / `r` when the channel is enabled and assigned to the stereo stream. */
  stream: ChanSel | null
}

export interface SetupIssue {
  id: string
  command: string
  detail?: string
}

export interface NodeView {
  node_id: string
  name: string
  display_name: string | null
  dup: boolean
  roles: string[]
  version: string
  target: string
  update_note: string | null
  ip: string
  online: boolean
  /** `wifi` / `wired`. Older agents omit this field. */
  link?: 'wifi' | 'wired' | null
  telemetry: Telemetry | null
  dscp?: number
  inputs?: InputView[]
  outputs?: InputView[]
  virtual_output?: boolean
  supports_virtual_output?: boolean
  soloist_key?: string | null
  spotify?: boolean
  sendspin?: boolean
  setup?: SetupIssue[] | null
  /** gpiochip0 line number; absent or null disables amplifier control. */
  amp_gpio?: number | null
  /** Invert polarity: active-low while playing, high while idle. */
  amp_invert?: boolean
}

export interface NodePatch {
  display_name?: string | null
  dscp?: number
  inputs?: { id: string; name?: string; enabled?: boolean }[]
  outputs?: { id: string; name?: string; enabled?: boolean }[]
  virtual_output?: boolean
  soloist_key?: string
  spotify?: boolean
  sendspin?: boolean
  capture_volume?: number
  playback_volume?: number
  device_volumes?: DeviceVolume[]
  amp_gpio?: number | null
  amp_invert?: boolean
}

export interface MasterInfo {
  addr: string
  node_id: string | null
}

export interface ZoneView {
  id: string
  name: string
  sources?: ZoneSource[]
  members: string[]
  active: boolean
  silence_timeout_s: number
  silence_threshold_db: number
  jb_ms: number
  silenced: boolean
  stolen: string[]
  maps: Record<string, ChannelMap>
  source_maps?: Record<string, Record<string, ChannelMap>>
}

export const api = {
  nodes: (): Promise<NodeView[]> => fetch('/api/nodes').then((r) => r.json()),
  release: (): Promise<{ version: string; assets: Record<string, { url: string; sha256: string }> }> =>
    fetch('/api/release').then((r) => r.json()),
  // Bypass server cache; triggered by the "Check for updates" button on Nodes.
  releaseFresh: async (): Promise<{ version: string; assets: Record<string, { url: string; sha256: string }> }> => {
    const r = await fetch('/api/release?fresh=1')
    if (!r.ok) throw new Error(String(r.status))
    return r.json()
  },
  updateNode: (id: string) => fetch(`/api/nodes/${id}/update`, { method: 'POST' }),
  updateAll: () => fetch('/api/update-all', { method: 'POST' }),
  startAll: () => fetch('/api/start-all', { method: 'POST' }),
  stopAll: () => fetch('/api/stop-all', { method: 'POST' }),
  nodeCmd: (id: string, cmd: 'start' | 'stop') =>
    fetch(`/api/nodes/${id}/${cmd}`, { method: 'POST' }),
  // display_name: null resets back to the node's system hostname.
  patchNode: (id: string, body: NodePatch) =>
    fetch(`/api/nodes/${id}`, {
      method: 'PATCH',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(body),
    }),
  master: (): Promise<MasterInfo> => fetch('/api/master').then((r) => r.json()),
  transfer: (node_id: string) =>
    fetch('/api/master/transfer', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ node_id }),
    }),
  zones: (): Promise<{ zones: ZoneView[] }> => fetch('/api/zones').then((r) => r.json()),
  createZone: (body: { name: string; sources?: ZoneSource[]; members: string[] }) =>
    fetch('/api/zones', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(body),
    }),
  patchZone: (id: string, body: {
    name?: string
    sources?: ZoneSource[]
    members?: string[]
    silence_timeout_s?: number
    silence_threshold_db?: number
    jb_ms?: number
    maps?: Record<string, ChannelMap>
    source_maps?: Record<string, Record<string, ChannelMap>>
  }) =>
    fetch(`/api/zones/${id}`, {
      method: 'PATCH',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(body),
    }),
  deleteZone: (id: string) => fetch(`/api/zones/${id}`, { method: 'DELETE' }),
  zoneCmd: (id: string, cmd: 'start' | 'stop') =>
    fetch(`/api/zones/${id}/${cmd}`, { method: 'POST' }),
}
