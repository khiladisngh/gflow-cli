"""Flow Agent Chat Turn (``gflow agent say``) on flow.google.com.

# This is made by Lumen.

Executes a live Flow Agent conversation turn over Google's WebChannel BidiStream
(``aisandbox-pa-webchannel.clients6.google.com/v1/flowCreationAgent/streamCreationAgentChat/channel``)
inside a checked-out Playwright ``Page`` on ``https://flow.google.com/project/<pid>``,
with authoritative readback via ``GN0Bre`` (:mod:`gflow_cli.api.transports.lumen_agent_threads`)
and before/after workspace diffing via ``Zzl0ze`` (:mod:`gflow_cli.api.transports.lumen_media`,
:mod:`gflow_cli.api.transports.lumen_collections`,
:mod:`gflow_cli.api.transports.lumen_characters`).

Verified wire protocol on ``flow.google.com`` (0-credit live captures):
* Init: ``POST .../channel?VER=8&RID=<rid>&CVER=22&X-HTTP-Session-Id=gsessionid&$httpHeaders=...``
  with body ``count=0`` -> ``x-http-session-id`` header (``gsessionid``) + ``[0, ["c", SID, ...]]``.
* Backchannel: ``GET .../channel?gsessionid=...&VER=8&RID=rpc&SID=...&AID=0&CI=0&TYPE=xmlhttp``
  streams length-prefixed JSON frames ``[[aid, [[turn_id, status_or_null, [event, ...]]]]]``;
  turn finishes when ``status_or_null`` is an integer (e.g. ``1``).
* Forward turn: ``POST .../channel?VER=8&gsessionid=...&SID=...&RID=<rid+1>&AID=...``
  with ``count=1&ofs=0&req0___data__=<_.p0 JSON>``:
  ``[[session_id, UserMessage], null, null, null, null,
    ["projects/<pid>", null, [recaptcha_token, 1], null, collection_id_or_null, turn_number]]``.
  reCAPTCHA Enterprise action is ``"CHAT_GENERATION"``.
* Permission gate (``Imc`` at ``event[14]``): answered on the same WebChannel via ``Kmc`` at
  ``_.p0`` index ``2``:
  - Decline (default): ``[null, null, [permission_id]]`` (byte-identical to Flow's UI Reject).
  - Approve once:      ``[null, null, [permission_id, true, 1]]`` (only when ``approve_spend=True``
    and ``0 <= credits <= remaining_budget``).
* Cleanup: ``POST .../channel?VER=8&gsessionid=...&SID=...&RID=<next>&TYPE=terminate``.

Zero signed CDN URLs, cookies, or tokens are exposed in any public DTO or JSON output.
"""

# This is made by Lumen.
from __future__ import annotations

import asyncio
import json
import os
import random
import re
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, cast

import structlog

from gflow_cli.api._engine import mint_evaluate_kwargs, retryable_engine_errors
from gflow_cli.api._flow_workspace import validate_image_file
from gflow_cli.api._sapisidhash import compute_sapisidhash
from gflow_cli.api.client import FlowApiClient
from gflow_cli.api.recaptcha import TokenMinter
from gflow_cli.api.refusal import unusual_activity_refusal
from gflow_cli.api.transports import (
    _lumen_wire,
    lumen_agent_threads,
    lumen_characters,
    lumen_collections,
    lumen_media,
)
from gflow_cli.api.transports._common import raise_if_known_landing
from gflow_cli.api.transports._mc_agent_mode import AgentModeMixin
from gflow_cli.api.transports._mc_channel_refusal import (
    channel_refusal,
    channel_refusal_reasons,
)
from gflow_cli.api.transports._mc_common import AGENT_MODE_CHIP, AGENT_PANEL
from gflow_cli.api.video import is_media_uuid
from gflow_cli.config import Settings, get_settings
from gflow_cli.errors import (
    AuthExpiredError,
    ConfigurationError,
    FlowApiError,
    GFlowError,
    RateLimitError,
    RecaptchaError,
    TransportTimeoutError,
    WafRejectionError,
    WireFormatError,
)

if TYPE_CHECKING:
    from collections.abc import Sequence

    from playwright.async_api import Page

    from gflow_cli.api.character import Character

log = structlog.get_logger(__name__)

_ORIGIN = "https://flow.google.com"
_BATCHEXECUTE = f"{_ORIGIN}/_/AiSandboxAngularFrontend/data/batchexecute"
_DEFAULT_WEBCHANNEL_HOST = "https://aisandbox-pa-webchannel.clients6.google.com"
_WEBCHANNEL_PATH = "/v1/flowCreationAgent/streamCreationAgentChat/channel"
_RECAPTCHA_ACTION = "CHAT_GENERATION"
_GRPC_NOT_FOUND = 5

_PAGE_READY_TIMEOUT_S = 20.0
_GN0BRE_SETTLE_TIMEOUT_S = 10.0
_GN0BRE_POLL_S = 1.5
_ASYNC_OUTPUT_MAX_WAIT_S = 360.0
_ASYNC_OUTPUT_POLL_S = 3.0
_ZZL0ZE_SETTLE_TIMEOUT_S = 12.0
_ZZL0ZE_POLL_S = 2.0
_MAX_THREAD_PAGES = 100

AgentSayStatus = Literal["completed", "awaiting_approval", "error", "cancelled"]

_REF_TOKEN_RE = re.compile(r"\{\{(ref\d*)\}\}|\{(ref(\d*))\}")
_UNMATCHED_AT_MENTION_RE = re.compile(r"(?<![\w\\])@([A-Z][A-Za-z0-9'-]+)")
_SIGNED_URL_RE = _lumen_wire.SIGNED_URL_RE

_SCRAPE_AGENT_WIZ_JS = """
() => {
    const w = window.WIZ_global_data || {};
    return {
        host: w.YmyN0b || '',
        apiKey: w.K21R3e || '',
        serverToken: w.y83d5b || '',
        authUser: String(w.QrtxK ?? '0'),
        at: w.SNlM0e || '',
        fsid: w.FdrFJe || '',
        bl: w.cfb2h || '',
        hasGrecaptcha: typeof grecaptcha !== 'undefined' && !!grecaptcha.enterprise,
    };
}
"""

_WEBCHANNEL_TURN_JS = r"""
async (cfg) => {
  const randZx = () => Math.random().toString(36).slice(2, 14);
  let rid = 10000 + Math.floor(Math.random() * 80000);
  let ofs = 0;
  let lastAid = 0;

  const headerLines = [
    `Authorization:${cfg.authHeader}`,
    `X-Goog-Api-Key:${cfg.apiKey}`,
    `X-Goog-AuthUser:${cfg.authUser}`,
  ];
  if (cfg.serverToken) {
    headerLines.push(`X-Server-Token:${cfg.serverToken}`);
  }
  headerLines.push('X-WebChannel-Content-Type:application/json+protobuf', '');

  const initParams = new URLSearchParams({
    VER: '8',
    RID: String(rid),
    CVER: '22',
    'X-HTTP-Session-Id': 'gsessionid',
    $httpHeaders: headerLines.join('\r\n'),
    zx: randZx(),
    t: '1',
  });
  const initResp = await fetch(`${cfg.baseUrl}?${initParams.toString()}`, {
    method: 'POST',
    credentials: 'include',
    headers: { 'content-type': 'application/x-www-form-urlencoded' },
    body: 'count=0',
  });
  const gsessionid = initResp.headers.get('x-http-session-id') || '';
  const initText = await initResp.text();
  if (!initResp.ok) {
    return { ok: false, stage: 'init', status: initResp.status, detail: initText.slice(0, 300) };
  }

  function parseFrames(buf) {
    const frames = [];
    let pos = 0;
    while (pos < buf.length) {
      while (pos < buf.length && (buf[pos] === '\n' || buf[pos] === '\r' || buf[pos] === ' ')) {
        pos++;
      }
      if (pos >= buf.length) break;
      const nl = buf.indexOf('\n', pos);
      if (nl === -1) break;
      const len = parseInt(buf.slice(pos, nl).trim(), 10);
      if (Number.isNaN(len) || len < 0) break;
      const start = nl + 1;
      if (start + len > buf.length) break;
      const raw = buf.slice(start, start + len);
      try {
        frames.push(JSON.parse(raw));
        pos = start + len;
      } catch (_e) {
        const nextNl = buf.indexOf('\n', start);
        if (nextNl === -1) break;
        const line = buf.slice(start, nextNl).trim();
        try {
          frames.push(JSON.parse(line));
          pos = nextNl + 1;
        } catch (_e2) {
          break;
        }
      }
    }
    return { frames, rest: buf.slice(pos) };
  }

  let sid = '';
  for (const frame of parseFrames(initText).frames) {
    if (!Array.isArray(frame)) continue;
    for (const entry of frame) {
      if (Array.isArray(entry) && Array.isArray(entry[1]) && entry[1][0] === 'c') {
        sid = String(entry[1][1] || '');
      }
    }
  }
  if (!sid) {
    return {
      ok: false,
      stage: 'init_sid',
      status: initResp.status,
      detail: 'missing WebChannel SID',
    };
  }

  async function sendForward(dataObj) {
    rid += 1;
    const params = new URLSearchParams({
      VER: '8',
      gsessionid,
      SID: sid,
      RID: String(rid),
      AID: String(lastAid),
      zx: randZx(),
      t: '1',
    });
    const body = new URLSearchParams({
      count: '1',
      ofs: String(ofs),
      req0___data__: JSON.stringify(dataObj),
    }).toString();
    ofs += 1;
    const resp = await fetch(`${cfg.baseUrl}?${params.toString()}`, {
      method: 'POST',
      credentials: 'include',
      headers: { 'content-type': 'application/x-www-form-urlencoded' },
      body,
    });
    return { status: resp.status, text: (await resp.text()).slice(0, 300) };
  }

  async function terminate() {
    rid += 1;
    const params = new URLSearchParams({
      VER: '8',
      gsessionid,
      SID: sid,
      RID: String(rid),
      TYPE: 'terminate',
      zx: randZx(),
    });
    try {
      await fetch(`${cfg.baseUrl}?${params.toString()}`, {
        method: 'POST',
        credentials: 'include',
        headers: { 'content-type': 'text/plain;charset=UTF-8' },
      });
    } catch (_e) {}
  }

  const controller = new AbortController();
  let timedOut = false;
  const timer = setTimeout(() => {
    timedOut = true;
    controller.abort();
  }, cfg.timeoutMs || 180000);

  const collectedEvents = [];
  const permDecisions = [];
  const refusedPermissionIds = [];
  const smFrames = [];
  const handledPerms = new Set();
  let creditsApproved = 0;
  let kmcUncertain = false;
  let turnId = null;
  let doneCode = null;
  let turnDone = false;
  let streamClosed = false;
  let streamStatus = 0;
  let streamError = null;
  let fwdStatus = 0;
  let reconnects = 0;
  let emptyReconnects = 0;

  function makeGetUrl(aid) {
    const getParams = new URLSearchParams({
      gsessionid,
      VER: '8',
      RID: 'rpc',
      SID: sid,
      AID: String(aid),
      CI: '0',
      TYPE: 'xmlhttp',
      zx: randZx(),
      t: '1',
    });
    return `${cfg.baseUrl}?${getParams.toString()}`;
  }

  let pendingGet = fetch(makeGetUrl(0), {
    method: 'GET',
    credentials: 'include',
    signal: controller.signal,
  });

  const fwd0 = await sendForward(cfg.payloadJson);
  fwdStatus = fwd0.status;
  if (fwdStatus !== 200) {
    clearTimeout(timer);
    controller.abort();
    await terminate();
    return { ok: false, stage: 'forward', status: fwdStatus, detail: fwd0.text };
  }

  try {
    while (!turnDone && !streamClosed && !timedOut) {
      const getResp = await pendingGet;
      pendingGet = null;
      streamStatus = getResp.status;
      if (!getResp.ok || !getResp.body) break;
      const aidBefore = lastAid;
      const evBefore = collectedEvents.length;
      const reader = getResp.body.getReader();
      const dec = new TextDecoder();
      let buf = '';
      while (!turnDone && !streamClosed) {
        const { done, value } = await reader.read();
        if (done) break;
        buf += dec.decode(value, { stream: true });
        const parsed = parseFrames(buf);
        buf = parsed.rest;
        for (const frame of parsed.frames) {
          if (!Array.isArray(frame)) continue;
          for (const entry of frame) {
            if (!Array.isArray(entry) || entry.length < 2) continue;
            if (typeof entry[0] === 'number') lastAid = entry[0];
            try {
              const rawEntry = JSON.stringify(entry);
              if (rawEntry.includes('"__sm__"')) {
                smFrames.push(rawEntry.slice(0, 4096));
              }
            } catch (_e) {}
            const body = entry[1];
            if (!Array.isArray(body) || body.length === 0) continue;
            if (body[0] === 'noop') continue;
            if (body[0] === 'stop' || body[0] === 'close') {
              streamClosed = true;
              break;
            }
            const turnResp = Array.isArray(body[0]) ? body[0] : body;
            if (!Array.isArray(turnResp)) continue;
            if (typeof turnResp[0] === 'string' && turnResp[0]) {
              turnId = turnResp[0];
            }
            const evList = Array.isArray(turnResp[2]) ? turnResp[2] : [];
            for (const ev of evList) {
              collectedEvents.push(ev);
              if (
                Array.isArray(ev) &&
                ev.length > 14 &&
                Array.isArray(ev[14]) &&
                typeof ev[14][0] === 'string' &&
                ev[14][0]
              ) {
                const perm = ev[14];
                const permId = perm[0];
                const credits = typeof perm[2] === 'number' ? perm[2] : null;
                if (!handledPerms.has(permId)) {
                  handledPerms.add(permId);
                  const canApprove = Boolean(
                    cfg.approveSpend &&
                    cfg.maxCredits > 0 &&
                    typeof credits === 'number' &&
                    credits >= 0 &&
                    (creditsApproved + credits) <= cfg.maxCredits
                  );
                  if (canApprove) {
                    try {
                      const kmcRes = await sendForward([null, null, [permId, true, 1]]);
                      if (!kmcRes || kmcRes.status !== 200) {
                        kmcUncertain = true;
                      } else {
                        creditsApproved += credits;
                        permDecisions.push([permId, true, 1]);
                      }
                    } catch (_kmcErr) {
                      kmcUncertain = true;
                    }
                  } else {
                    refusedPermissionIds.push(permId);
                    await sendForward([null, null, [permId]]);
                    permDecisions.push([permId, false, 1]);
                  }
                }
              }
            }
            if (typeof turnResp[1] === 'number') {
              doneCode = turnResp[1];
              turnDone = true;
              controller.abort();
              break;
            }
          }
          if (turnDone || streamClosed) break;
        }
      }
      if (!turnDone && !streamClosed && !timedOut) {
        const progressed = (lastAid !== aidBefore) || (collectedEvents.length > evBefore);
        emptyReconnects = progressed ? 0 : (emptyReconnects + 1);
        reconnects += 1;
        if (emptyReconnects >= 3 || reconnects >= 12) break;
        await new Promise((r) => setTimeout(r, 250));
        if (turnDone || streamClosed || timedOut) break;
        pendingGet = fetch(makeGetUrl(lastAid), {
          method: 'GET',
          credentials: 'include',
          signal: controller.signal,
        });
      }
    }
  } catch (e) {
    if (!turnDone) {
      streamError = String(e);
    }
  } finally {
    clearTimeout(timer);
    if (turnDone || fwdStatus !== 200) {
      await terminate();
    }
  }

  return {
    ok: streamStatus === 200 && fwdStatus === 200 && !timedOut && !kmcUncertain,
    timedOut,
    streamStatus,
    fwdStatus,
    streamError,
    kmcUncertain,
    smFrames,
    turnId,
    doneCode,
    turnDone,
    streamClosed,
    reconnects,
    creditsApproved,
    refusedPermissionIds,
    permDecisions,
    events: collectedEvents,
  };
}
"""


# ---------------------------------------------------------------------------
# Public DTOs (zero signed URLs exposed anywhere)
# ---------------------------------------------------------------------------


# This is made by Lumen.
@dataclass(frozen=True)
class ResolvedMediaRef:
    """One validated media item referenced by ``--ref`` in ``gflow agent say``."""

    media_id: str
    workflow_id: str | None = None
    label: str = ""
    uploaded: bool = False


# This is made by Lumen.
@dataclass(frozen=True)
class ResolvedCharacterRef:
    """One validated project character referenced by ``--character`` or ``@Name``."""

    entity_id: str
    display_name: str


# This is made by Lumen.
@dataclass(frozen=True)
class WorkspaceMediaRename:
    """A media item whose display title changed during an Agent turn."""

    media_id: str
    workflow_id: str
    old_title: str
    new_title: str

    def to_dict(self) -> dict[str, Any]:
        """Serialize for ``--json`` output."""
        return {
            "media_id": self.media_id,
            "workflow_id": self.workflow_id,
            "old_title": self.old_title,
            "new_title": self.new_title,
        }


# This is made by Lumen.
@dataclass(frozen=True)
class WorkspaceCollectionRename:
    """A collection whose display name changed during an Agent turn."""

    collection_id: str
    old_name: str
    new_name: str

    def to_dict(self) -> dict[str, Any]:
        """Serialize for ``--json`` output."""
        return {
            "collection_id": self.collection_id,
            "old_name": self.old_name,
            "new_name": self.new_name,
        }


# This is made by Lumen.
@dataclass(frozen=True)
class WorkspaceMembershipChange:
    """A media item whose collection membership changed during an Agent turn."""

    media_id: str
    workflow_id: str
    old_collection_ids: tuple[str, ...]
    new_collection_ids: tuple[str, ...]
    old_collection_names: tuple[str, ...]
    new_collection_names: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        """Serialize for ``--json`` output."""
        return {
            "media_id": self.media_id,
            "workflow_id": self.workflow_id,
            "old_collection_ids": list(self.old_collection_ids),
            "new_collection_ids": list(self.new_collection_ids),
            "old_collection_names": list(self.old_collection_names),
            "new_collection_names": list(self.new_collection_names),
        }


# This is made by Lumen.
@dataclass(frozen=True)
class WorkspaceSnapshot:
    """Immutable before/after project snapshot parsed from ``Zzl0ze`` (zero signed URLs)."""

    project_id: str
    media: tuple[lumen_media.RemoteMediaItem, ...] = ()
    collections: tuple[lumen_collections.RemoteCollection, ...] = ()
    characters: tuple[Character, ...] = ()

    @classmethod
    def from_zzl0ze(cls, project_id: str, zzl0ze_payload: object) -> WorkspaceSnapshot:
        """Build an active-items snapshot from a raw ``Zzl0ze`` batchexecute frame."""
        all_media = lumen_media.parse_project_media(project_id, zzl0ze_payload)
        active_media = tuple(item for item in all_media if not item.is_trashed)
        collections = tuple(lumen_collections.parse_project_collections(project_id, zzl0ze_payload))
        chars: tuple[Character, ...] = ()
        if isinstance(zzl0ze_payload, list):
            top = cast("list[Any]", zzl0ze_payload)
            if len(top) > 5:
                chars = tuple(
                    char
                    for char, _slots in lumen_characters.parse_project_characters(project_id, top)
                )
        return cls(
            project_id=project_id,
            media=active_media,
            collections=collections,
            characters=chars,
        )

    def media_by_id(self) -> dict[str, lumen_media.RemoteMediaItem]:
        """Index active media items by ``media_id``."""
        return {item.media_id: item for item in self.media}

    def collections_by_id(self) -> dict[str, lumen_collections.RemoteCollection]:
        """Index active collections by ``collection_id``."""
        return {col.collection_id: col for col in self.collections}


# This is made by Lumen.
@dataclass(frozen=True)
class WorkspaceDiff:
    """Structured before/after workspace delta observed across one Agent turn."""

    added_media: tuple[lumen_media.RemoteMediaItem, ...] = ()
    removed_media: tuple[lumen_media.RemoteMediaItem, ...] = ()
    renamed_media: tuple[WorkspaceMediaRename, ...] = ()
    added_collections: tuple[lumen_collections.RemoteCollection, ...] = ()
    removed_collections: tuple[lumen_collections.RemoteCollection, ...] = ()
    renamed_collections: tuple[WorkspaceCollectionRename, ...] = ()
    membership_changes: tuple[WorkspaceMembershipChange, ...] = ()

    @property
    def has_changes(self) -> bool:
        """Return True when any media, collection, rename, or membership changed."""
        return any(
            (
                self.added_media,
                self.removed_media,
                self.renamed_media,
                self.added_collections,
                self.removed_collections,
                self.renamed_collections,
                self.membership_changes,
            )
        )

    def to_dict(self) -> dict[str, Any]:
        """Serialize for ``--json`` output (zero signed URLs)."""
        return {
            "has_changes": self.has_changes,
            "added_media": [item.to_dict() for item in self.added_media],
            "removed_media": [item.to_dict() for item in self.removed_media],
            "renamed_media": [item.to_dict() for item in self.renamed_media],
            "added_collections": [col.to_dict() for col in self.added_collections],
            "removed_collections": [col.to_dict() for col in self.removed_collections],
            "renamed_collections": [col.to_dict() for col in self.renamed_collections],
            "membership_changes": [chg.to_dict() for chg in self.membership_changes],
        }


# This is made by Lumen.
@dataclass(frozen=True)
class AgentSayRequest:
    """Validated inputs for executing one Flow Agent chat turn."""

    prompt: str
    project_id: str
    thread_id: str | None = None
    refs: tuple[str, ...] = ()
    characters: tuple[str, ...] = ()
    collection_id: str | None = None
    approve_spend: bool = False
    max_credits: int = 0
    download_dir: Path | None = None
    timeout_s: float = 180.0
    expected_outputs: int | None = None


# This is made by Lumen.
@dataclass(frozen=True)
class AgentSayResult:
    """Structured result of one Flow Agent chat turn (zero signed URLs)."""

    project_id: str
    thread_id: str
    turn_id: str | None = None
    turn_state: str = "unknown"
    status: AgentSayStatus = "completed"
    assistant_text: str = ""
    outputs: tuple[lumen_agent_threads.AgentGeneratedOutput, ...] = ()
    actions: tuple[lumen_agent_threads.AgentAction, ...] = ()
    pending_permissions: tuple[lumen_agent_threads.AgentPermissionRequest, ...] = ()
    permissions: tuple[lumen_agent_threads.AgentPermissionRequest, ...] = ()
    workspace_diff: WorkspaceDiff = field(default_factory=WorkspaceDiff)
    downloaded_paths: tuple[Path, ...] = ()
    credits_approved: int = 0

    def to_dict(self) -> dict[str, Any]:
        """Serialize for ``--json`` output (zero signed URLs)."""
        return {
            "project_id": self.project_id,
            "thread_id": self.thread_id,
            "turn_id": self.turn_id,
            "turn_state": self.turn_state,
            "status": self.status,
            "assistant_text": _strip_signed_urls(self.assistant_text),
            "outputs": [out.to_dict() for out in self.outputs],
            "actions": [act.to_dict() for act in self.actions],
            "pending_permissions": [perm.to_dict() for perm in self.pending_permissions],
            "permissions": [perm.to_dict() for perm in self.permissions],
            "workspace_diff": self.workspace_diff.to_dict(),
            "downloaded_paths": [str(p) for p in self.downloaded_paths],
            "credits_approved": self.credits_approved,
        }


# ---------------------------------------------------------------------------
# Pure workspace diffing
# ---------------------------------------------------------------------------


_strip_signed_urls = _lumen_wire.strip_signed_urls


# This is made by Lumen.
def compute_workspace_diff(
    before: WorkspaceSnapshot,
    after: WorkspaceSnapshot,
    *,
    exclude_added_media_ids: frozenset[str] = frozenset(),
) -> WorkspaceDiff:
    """Compute structured before/after workspace changes from two ``Zzl0ze`` snapshots."""
    before_media = before.media_by_id()
    after_media = after.media_by_id()
    before_cols = before.collections_by_id()
    after_cols = after.collections_by_id()

    added_media = tuple(
        item
        for mid, item in after_media.items()
        if mid not in before_media and mid not in exclude_added_media_ids
    )
    removed_media = tuple(item for mid, item in before_media.items() if mid not in after_media)

    renamed_media: list[WorkspaceMediaRename] = []
    membership_changes: list[WorkspaceMembershipChange] = []
    for mid, prev in before_media.items():
        cur = after_media.get(mid)
        if cur is None:
            continue
        if prev.title != cur.title:
            renamed_media.append(
                WorkspaceMediaRename(
                    media_id=mid,
                    workflow_id=cur.workflow_id,
                    old_title=prev.title,
                    new_title=cur.title,
                )
            )
        if prev.collection_ids != cur.collection_ids:
            membership_changes.append(
                WorkspaceMembershipChange(
                    media_id=mid,
                    workflow_id=cur.workflow_id,
                    old_collection_ids=prev.collection_ids,
                    new_collection_ids=cur.collection_ids,
                    old_collection_names=prev.collection_names,
                    new_collection_names=cur.collection_names,
                )
            )

    added_collections = tuple(col for cid, col in after_cols.items() if cid not in before_cols)
    removed_collections = tuple(col for cid, col in before_cols.items() if cid not in after_cols)
    renamed_collections = tuple(
        WorkspaceCollectionRename(
            collection_id=cid,
            old_name=prev.name,
            new_name=after_cols[cid].name,
        )
        for cid, prev in before_cols.items()
        if cid in after_cols and prev.name != after_cols[cid].name
    )

    return WorkspaceDiff(
        added_media=added_media,
        removed_media=removed_media,
        renamed_media=tuple(renamed_media),
        added_collections=added_collections,
        removed_collections=removed_collections,
        renamed_collections=renamed_collections,
        membership_changes=tuple(membership_changes),
    )


# ---------------------------------------------------------------------------
# Pure credit-approval guard & payload builders
# ---------------------------------------------------------------------------


# This is made by Lumen.
def validate_spend_options(*, approve_spend: bool, max_credits: int) -> None:
    """Enforce paired ``--approve-spend`` and ``--max-credits > 0`` safety guard."""
    if max_credits < 0:
        msg = "--max-credits must be a non-negative integer."
        raise ValueError(msg)
    if approve_spend and max_credits <= 0:
        msg = "--approve-spend requires --max-credits > 0."
        raise ValueError(msg)
    if not approve_spend and max_credits > 0:
        msg = "--max-credits > 0 requires --approve-spend."
        raise ValueError(msg)


# This is made by Lumen.
def decide_permission_action(
    perm: lumen_agent_threads.AgentPermissionRequest,
    *,
    approve_spend: bool,
    max_credits: int,
    credits_already_approved: int = 0,
) -> tuple[bool, int]:
    """Fail-closed credit gate decision returning ``(approved, credits_to_commit)``."""
    if not approve_spend or max_credits <= 0:
        return False, 0
    if perm.credits is None or perm.credits < 0:
        return False, 0
    if credits_already_approved + perm.credits > max_credits:
        return False, 0
    return True, perm.credits


# This is made by Lumen.
def resolve_character_reference(
    characters: Sequence[Character],
    selector: str,
    *,
    project_id: str,
) -> ResolvedCharacterRef:
    """Resolve a character selector (entity UUID or case-insensitive display name)."""
    needle = selector.strip()
    low = needle.lower()
    for char in characters:
        if char.entity_id.lower() == low:
            return ResolvedCharacterRef(entity_id=char.entity_id, display_name=char.display_name)
    matches = [char for char in characters if char.display_name.strip().lower() == low]
    if len(matches) == 1:
        return ResolvedCharacterRef(
            entity_id=matches[0].entity_id, display_name=matches[0].display_name
        )
    if len(matches) > 1:
        ids = ", ".join(c.entity_id for c in matches)
        raise ConfigurationError(
            detail=(
                f"Ambiguous character {needle!r} in project {project_id!r} "
                f"(matches: {ids}). Pass the character entity ID instead."
            ),
            remediation="Run `gflow character list --project <id>` to inspect entity IDs.",
        )
    raise ConfigurationError(
        detail=f"Character {needle!r} not found in project {project_id!r}.",
        remediation="Run `gflow character list --project <id>` to list available characters.",
    )


def _append_literal(segments: list[list[Any]], text: str) -> None:
    if not text:
        return
    if segments and len(segments[-1]) == 1 and isinstance(segments[-1][0], str):
        segments[-1][0] += text
    else:
        segments.append([text])


def _build_char_name_lookup(
    available_characters: Sequence[Character],
    explicit_characters: Sequence[ResolvedCharacterRef],
) -> tuple[dict[str, list[ResolvedCharacterRef]], list[str]]:
    explicit_by_name: dict[str, ResolvedCharacterRef] = {
        c.display_name.strip().lower(): c for c in explicit_characters if c.display_name.strip()
    }
    by_name: dict[str, list[ResolvedCharacterRef]] = {}
    for char in available_characters:
        key = char.display_name.strip().lower()
        if not key:
            continue
        ref = ResolvedCharacterRef(entity_id=char.entity_id, display_name=char.display_name)
        by_name.setdefault(key, []).append(ref)
    for key, exp in explicit_by_name.items():
        # Explicit --character disambiguates an identical display name for @Name mentions.
        by_name[key] = [exp]
    ordered_names = sorted(
        {ref.display_name.strip() for refs in by_name.values() for ref in refs if ref.display_name},
        key=len,
        reverse=True,
    )
    return by_name, ordered_names


def _warn_unmatched_mentions(
    text: str,
    *,
    by_name: dict[str, list[ResolvedCharacterRef]],
) -> None:
    for match in _UNMATCHED_AT_MENTION_RE.finditer(text):
        token = match.group(1)
        if token.lower() not in by_name:
            log.warning("lumen.agent_chat.unmatched_character_mention", mention=f"@{token}")


def _expand_character_mentions(
    text: str,
    *,
    by_name: dict[str, list[ResolvedCharacterRef]],
    char_pattern: re.Pattern[str] | None,
    segments: list[list[Any]],
    mentioned_chars: list[ResolvedCharacterRef],
) -> None:
    if not text:
        return
    if char_pattern is None:
        _warn_unmatched_mentions(text, by_name=by_name)
        _append_literal(segments, text.replace(r"\@", "@"))
        return

    cursor = 0
    for match in char_pattern.finditer(text):
        start, end = match.span()
        if start > cursor:
            unmatched = text[cursor:start]
            _warn_unmatched_mentions(unmatched, by_name=by_name)
            _append_literal(segments, unmatched)
        token = match.group(0)
        if token.startswith(r"\@"):
            _append_literal(segments, "@" + token[2:])
            cursor = end
            continue
        matched_name = match.group(1)
        candidates = by_name.get(matched_name.strip().lower(), [])
        if len(candidates) > 1:
            ids = ", ".join(c.entity_id for c in candidates)
            raise ConfigurationError(
                detail=(
                    f"Ambiguous @{matched_name} mention matches multiple characters ({ids}). "
                    "Pass --character <entity_id> to disambiguate."
                ),
            )
        if len(candidates) == 1:
            char = candidates[0]
            segments.append([None, [None, None, [char.entity_id, char.display_name]]])
            mentioned_chars.append(char)
        else:
            _warn_unmatched_mentions(token, by_name=by_name)
            _append_literal(segments, token)
        cursor = end
    if cursor < len(text):
        tail = text[cursor:]
        _warn_unmatched_mentions(tail, by_name=by_name)
        _append_literal(segments, tail)


def _compile_character_pattern(ordered_names: Sequence[str]) -> re.Pattern[str] | None:
    if not ordered_names:
        return None
    escaped = "|".join(re.escape(name) for name in ordered_names)
    return re.compile(
        rf"\\@(?:{escaped})(?=$|[^\w])|(?<![\w\\])@({escaped})(?=$|[^\w])",
        re.IGNORECASE,
    )


def _resolve_ref_placeholder(
    index_digits: str,
    media_refs: Sequence[ResolvedMediaRef],
) -> ResolvedMediaRef:
    idx = 1 if not index_digits else int(index_digits)
    if idx < 1 or idx > len(media_refs):
        token = "{ref}" if not index_digits else f"{{ref{index_digits}}}"
        raise ConfigurationError(
            detail=(
                f"Prompt placeholder {token} is out of range: "
                f"{len(media_refs)} --ref argument(s) provided."
            ),
            remediation=(
                "Pass enough --ref options (1-based: {ref}/{ref1}, {ref2}, ...) "
                "or escape literal braces as {{ref}}."
            ),
        )
    return media_refs[idx - 1]


# This is made by Lumen.
def parse_prompt_mentions(
    prompt: str,
    *,
    media_refs: Sequence[ResolvedMediaRef] = (),
    available_characters: Sequence[Character] = (),
    explicit_characters: Sequence[ResolvedCharacterRef] = (),
) -> tuple[list[list[Any]], tuple[ResolvedMediaRef, ...], tuple[ResolvedCharacterRef, ...]]:
    """Parse ``{ref}``/``{refN}`` and ``@Character`` mentions into ``_.D_`` segments."""
    by_name, ordered_names = _build_char_name_lookup(available_characters, explicit_characters)
    char_pattern = _compile_character_pattern(ordered_names)

    segments: list[list[Any]] = []
    mentioned_chars: list[ResolvedCharacterRef] = []
    cursor = 0
    for match in _REF_TOKEN_RE.finditer(prompt):
        start, end = match.span()
        if start > cursor:
            _expand_character_mentions(
                prompt[cursor:start],
                by_name=by_name,
                char_pattern=char_pattern,
                segments=segments,
                mentioned_chars=mentioned_chars,
            )
        escaped_ref = match.group(1)
        if escaped_ref is not None:
            _append_literal(segments, "{" + escaped_ref + "}")
        else:
            ref = _resolve_ref_placeholder(match.group(3) or "", media_refs)
            label = ref.label or ref.media_id
            segments.append([None, [[ref.media_id, label]]])
        cursor = end

    if cursor < len(prompt):
        _expand_character_mentions(
            prompt[cursor:],
            by_name=by_name,
            char_pattern=char_pattern,
            segments=segments,
            mentioned_chars=mentioned_chars,
        )

    if not segments:
        segments.append([prompt])

    attached_media = _dedupe_media_refs(media_refs)
    attached_chars = _dedupe_char_refs([*explicit_characters, *mentioned_chars])
    return segments, attached_media, attached_chars


def _dedupe_media_refs(refs: Sequence[ResolvedMediaRef]) -> tuple[ResolvedMediaRef, ...]:
    seen: set[str] = set()
    out: list[ResolvedMediaRef] = []
    for ref in refs:
        if ref.media_id not in seen:
            seen.add(ref.media_id)
            out.append(ref)
    return tuple(out)


def _dedupe_char_refs(refs: Sequence[ResolvedCharacterRef]) -> tuple[ResolvedCharacterRef, ...]:
    seen: set[str] = set()
    out: list[ResolvedCharacterRef] = []
    for ref in refs:
        if ref.entity_id not in seen:
            seen.add(ref.entity_id)
            out.append(ref)
    return tuple(out)


# This is made by Lumen.
def build_user_message_payload(
    segments: Sequence[list[Any]],
    *,
    media_refs: Sequence[ResolvedMediaRef] = (),
    character_refs: Sequence[ResolvedCharacterRef] = (),
) -> list[Any]:
    """Build ``_.D_`` (UserMessage) protobuf JSON-array payload."""
    media_slot: list[list[str]] | None = (
        [[ref.media_id, ref.label or ref.media_id] for ref in media_refs] if media_refs else None
    )
    char_slot: list[list[str]] | None = (
        [[ref.entity_id, ref.display_name] for ref in character_refs] if character_refs else None
    )
    msg: list[Any] = [[list(segments)], media_slot, None, char_slot]
    while len(msg) > 1 and msg[-1] is None:
        msg.pop()
    return msg


# This is made by Lumen.
def build_agent_turn_payload(
    session_id: str,
    project_id: str,
    user_message: list[Any],
    *,
    recaptcha_token: str,
    turn_number: int = 1,
    collection_id: str | None = None,
) -> list[Any]:
    """Build ``_.p0`` WebChannel chat turn payload."""
    return [
        [session_id, user_message],
        None,
        None,
        None,
        None,
        [f"projects/{project_id}", None, [recaptcha_token, 1], None, collection_id, turn_number],
    ]


# This is made by Lumen.
def build_permission_response_payload(
    permission_id: str,
    *,
    approved: bool,
    scope: int = 1,
) -> list[Any]:
    """Build ``_.p0`` carrying ``_.Kmc`` credit-permission decision at index 2."""
    if not approved:
        return [None, None, [permission_id]]
    return [None, None, [permission_id, True, scope]]


# This is made by Lumen.
def parse_webchannel_frames(text: str) -> list[Any]:
    """Parse Google WebChannel length-prefixed JSON frames (pure Python utility)."""
    frames: list[Any] = []
    pos = 0
    total = len(text)
    while pos < total:
        while pos < total and text[pos] in "\r\n ":
            pos += 1
        if pos >= total:
            break
        nl = text.find("\n", pos)
        if nl == -1:
            break
        try:
            length = int(text[pos:nl].strip())
        except ValueError:
            break
        start = nl + 1
        if length < 0 or start + length > total:
            break
        chunk = text[start : start + length]
        try:
            frames.append(json.loads(chunk))
            pos = start + length
            continue
        except ValueError:
            next_nl = text.find("\n", start)
            if next_nl == -1:
                break
            frames.append(json.loads(text[start:next_nl].strip()))
            pos = next_nl + 1
    return frames


# ---------------------------------------------------------------------------
# Page-context batchexecute & panel-state helpers
# ---------------------------------------------------------------------------


_build_batchexecute_post = _lumen_wire.build_batchexecute_post


async def _page_rpc(
    page: Page,
    rpcid: str,
    payload_obj: list[Any],
    *,
    source_path: str,
    target_label: str | None = None,
) -> Any:
    return await _lumen_wire.page_rpc(
        page,
        rpcid,
        payload_obj,
        source_path=source_path,
        target_label=target_label,
        at_label="lumen.agent_chat",
    )


async def _ensure_project_page_ready(page: Page, project_id: str) -> dict[str, Any]:
    target = f"{_ORIGIN}/project/{project_id}"
    cur = getattr(page, "url", "") or ""
    if not cur.startswith(target):
        await page.goto(target, wait_until="domcontentloaded", timeout=45_000)
        await raise_if_known_landing(page, requested=target, at="lumen.agent_chat")
    deadline = time.monotonic() + _PAGE_READY_TIMEOUT_S
    last_info: dict[str, Any] = {}
    while True:
        raw = await cast("Any", page.evaluate)(_SCRAPE_AGENT_WIZ_JS, **mint_evaluate_kwargs())
        last_info = cast("dict[str, Any]", raw) if isinstance(raw, dict) else {}
        if last_info.get("apiKey") and last_info.get("at") and last_info.get("hasGrecaptcha"):
            return last_info
        if time.monotonic() >= deadline:
            break
        await asyncio.sleep(0.5)
    if not last_info.get("at"):
        raise AuthExpiredError(
            "Signed out of Flow: missing 'at' token in project page", charged="no"
        )
    if not last_info.get("apiKey"):
        raise WireFormatError(
            detail="Flow project page missing WebChannel API key (WIZ_global_data.K21R3e)",
            route="agent:webchannel",
            charged="no",
        )
    return last_info


async def _build_sapisid_auth_header(page: Page) -> str:
    cookies = await page.context.cookies(_ORIGIN)
    cmap = {str(c.get("name", "")): str(c.get("value", "")) for c in cookies}
    ts = int(time.time())
    sapisid = cmap.get("SAPISID") or cmap.get("__Secure-3PAPISID") or ""
    p1 = cmap.get("__Secure-1PAPISID") or sapisid
    p3 = cmap.get("__Secure-3PAPISID") or sapisid
    if not sapisid:
        raise AuthExpiredError(
            "Signed out of Flow: missing SAPISID cookie for WebChannel auth", charged="no"
        )
    parts = [
        f"SAPISIDHASH {compute_sapisidhash(timestamp=ts, sapisid=sapisid, origin=_ORIGIN)}",
        f"SAPISID1PHASH {compute_sapisidhash(timestamp=ts, sapisid=p1, origin=_ORIGIN)}",
        f"SAPISID3PHASH {compute_sapisidhash(timestamp=ts, sapisid=p3, origin=_ORIGIN)}",
    ]
    return " ".join(parts)


async def _capture_panel_state(page: Page) -> tuple[bool, bool]:
    try:
        panel_open = bool(await page.locator(AGENT_PANEL).first.is_visible())
    except retryable_engine_errors():
        panel_open = False
    try:
        chip_pressed = bool(await page.locator(AGENT_MODE_CHIP).first.count())
    except retryable_engine_errors():
        chip_pressed = False
    return panel_open, chip_pressed


async def _restore_panel_state(page: Page, *, was_panel_open: bool, was_chip_pressed: bool) -> None:
    if was_panel_open:
        return
    try:
        if await page.locator(AGENT_PANEL).first.is_visible():
            await AgentModeMixin._close_agent_panel(page)  # noqa: SLF001  # pyright: ignore[reportPrivateUsage]
        if not was_chip_pressed and await page.locator(AGENT_MODE_CHIP).first.count():
            await AgentModeMixin._exit_agent_mode(page)  # noqa: SLF001  # pyright: ignore[reportPrivateUsage]
    except Exception as exc:  # noqa: BLE001 - best-effort cleanup must not mask turn result
        log.warning(
            "lumen.agent_chat.panel_restore_failed",
            error=_lumen_wire.redact_error_text(str(exc))[:200],
        )


# ---------------------------------------------------------------------------
# Pre-turn target resolution (refs, thread, collection, characters)
# ---------------------------------------------------------------------------


async def _classify_refs(refs: Sequence[str]) -> list[tuple[str, str | Path]]:
    classified: list[tuple[str, str | Path]] = []
    for raw in refs:
        cleaned = raw.strip()
        if not cleaned:
            raise ConfigurationError(detail="--ref must not be empty or blank.")
        if is_media_uuid(cleaned):
            classified.append(("uuid", cleaned))
            continue
        path = Path(cleaned)
        try:
            await validate_image_file(path)
        except (OSError, ValueError) as exc:
            raise ConfigurationError(detail=f"cannot use {path.name} as --ref: {exc}") from exc
        classified.append(("file", path))
    return classified


async def _upload_local_refs(
    client: FlowApiClient,
    project_id: str,
    classified: Sequence[tuple[str, str | Path]],
) -> tuple[dict[int, ResolvedMediaRef], frozenset[str]]:
    uploaded_by_pos: dict[int, ResolvedMediaRef] = {}
    uploaded_ids: set[str] = set()
    for idx, (kind, value) in enumerate(classified):
        if kind != "file":
            continue
        assert isinstance(value, Path)
        asset = await client.upload_image(project_id, value)
        uploaded_by_pos[idx] = ResolvedMediaRef(
            media_id=asset.name,
            workflow_id=asset.workflow_id or None,
            label=asset.display_name or value.name,
            uploaded=True,
        )
        uploaded_ids.add(asset.name)
    return uploaded_by_pos, frozenset(uploaded_ids)


async def _resolve_uuid_ref(
    page: Page,
    project_id: str,
    raw_uuid: str,
    snapshot: WorkspaceSnapshot,
) -> ResolvedMediaRef:
    media_map = snapshot.media_by_id()
    if raw_uuid in media_map:
        item = media_map[raw_uuid]
        return ResolvedMediaRef(
            media_id=item.media_id,
            workflow_id=item.workflow_id,
            label=item.title or item.media_id,
        )
    for item in snapshot.media:
        if item.workflow_id == raw_uuid and item.is_primary:
            return ResolvedMediaRef(
                media_id=item.media_id,
                workflow_id=item.workflow_id,
                label=item.title or item.media_id,
            )
    for item in snapshot.media:
        if item.workflow_id == raw_uuid:
            return ResolvedMediaRef(
                media_id=item.media_id,
                workflow_id=item.workflow_id,
                label=item.title or item.media_id,
            )
    # Fallback to direct as29s lookup in case Zzl0ze has eventual-consistency lag.
    raw_media = await _page_rpc(
        page,
        lumen_media.GET_MEDIA_RPC,
        lumen_media.build_get_media_payload(raw_uuid),
        source_path=f"/project/{project_id}",
        target_label=f"Media {raw_uuid!r}",
    )
    parsed = lumen_media.parse_get_media_response(raw_media)
    if parsed.project_id != project_id:
        raise FlowApiError(
            f"Media {raw_uuid!r} does not belong to project {project_id!r}",
            status=404,
            code=_GRPC_NOT_FOUND,
            route=f"batchexecute:{lumen_media.GET_MEDIA_RPC}",
            charged="no",
        )
    return ResolvedMediaRef(
        media_id=parsed.media_id,
        workflow_id=parsed.workflow_id,
        label=parsed.media_id,
    )


async def _resolve_all_refs(
    page: Page,
    project_id: str,
    classified: Sequence[tuple[str, str | Path]],
    uploaded_by_pos: dict[int, ResolvedMediaRef],
    snapshot: WorkspaceSnapshot,
) -> list[ResolvedMediaRef]:
    resolved: list[ResolvedMediaRef] = []
    for idx, (kind, value) in enumerate(classified):
        if kind == "file":
            resolved.append(uploaded_by_pos[idx])
        else:
            assert isinstance(value, str)
            resolved.append(await _resolve_uuid_ref(page, project_id, value, snapshot))
    return resolved


async def _verify_existing_thread(page: Page, project_id: str, thread_id: str) -> tuple[str, int]:
    """Verify ``thread_id`` belongs to ``project_id`` and return ``(thread_id, next_turn_num)``."""
    needle = thread_id.strip().lower()
    source_path = f"/project/{project_id}"
    found_id: str | None = None
    seen_tokens: set[str] = set()
    page_token: str | None = None
    for _ in range(_MAX_THREAD_PAGES):
        raw = await _page_rpc(
            page,
            lumen_agent_threads.LIST_THREADS_RPC,
            lumen_agent_threads.build_list_threads_payload(
                project_id, page_size=100, page_token=page_token
            ),
            source_path=source_path,
            target_label=f"Project {project_id!r}",
        )
        rows, next_token = lumen_agent_threads.parse_list_threads_page(project_id, raw)
        for row in rows:
            if row.thread_id.lower() == needle:
                found_id = row.thread_id
                break
        if found_id is not None or not next_token or next_token in seen_tokens:
            break
        seen_tokens.add(next_token)
        page_token = next_token

    if found_id is None:
        raise FlowApiError(
            f"Agent thread {thread_id!r} not found in project {project_id!r} on flow.google.com",
            status=404,
            code=_GRPC_NOT_FOUND,
            route=f"batchexecute:{lumen_agent_threads.LIST_THREADS_RPC}",
            charged="no",
        )

    raw_detail = await _page_rpc(
        page,
        lumen_agent_threads.GET_THREAD_RPC,
        lumen_agent_threads.build_get_thread_payload(found_id),
        source_path=source_path,
        target_label=f"Agent thread {found_id!r}",
    )
    detail = lumen_agent_threads.parse_thread_detail(project_id, raw_detail)
    return found_id, len(detail.turns) + 1


# ---------------------------------------------------------------------------
# Stream result decoding & authoritative post-turn readback
# ---------------------------------------------------------------------------


def _raise_for_sm_refusals(raw: dict[str, Any]) -> None:
    sm_raw = raw.get("smFrames")
    if not isinstance(sm_raw, list):
        return
    fwd_sent = raw.get("fwdStatus") == 200
    reasons: list[str] = []
    for frame in cast("list[Any]", sm_raw):
        if isinstance(frame, str):
            reasons.extend(channel_refusal_reasons(frame))
    if not reasons:
        return
    waf = channel_refusal(reasons)
    if waf is not None:
        if not fwd_sent:
            waf.charged = "no"
            waf.next_action = "wait"
        raise waf
    typed = _lumen_wire.classify_error_reasons(
        reasons,
        route="webchannel:streamCreationAgentChat",
        charged="maybe" if fwd_sent else "no",
        next_action="reconcile" if fwd_sent else "wait",
    )
    if typed is not None:
        raise typed


def _raise_for_webchannel_failure(raw: dict[str, Any], *, timeout_s: float) -> bool:
    """Raise typed errors on WebChannel refusals/uncertain spend.

    Returns ``True`` when the forward POST succeeded (HTTP 200) but the stream dropped before
    ``turnDone`` so the caller should poll ``GN0Bre`` for the remaining timeout budget.
    """
    _raise_for_sm_refusals(raw)
    if raw.get("kmcUncertain"):
        raise TransportTimeoutError(
            detail="Credit approval (Kmc) outcome uncertain; check Flow before retrying",
            route="agent:webchannel",
            charged="maybe",
            next_action="reconcile",
            retryable=False,
        )
    if raw.get("timedOut"):
        raise TransportTimeoutError(
            detail=f"Flow Agent chat turn timed out after {timeout_s:.0f}s",
            route="agent:webchannel",
            charged="maybe",
            next_action="reconcile",
            retryable=False,
        )
    if raw.get("ok") and raw.get("turnDone", True):
        return False
    fwd_sent = raw.get("fwdStatus") == 200
    status = int(raw.get("status") or raw.get("streamStatus") or raw.get("fwdStatus") or 0)
    stage = str(raw.get("stage") or "stream")
    detail = _lumen_wire.redact_error_text(str(raw.get("detail") or raw.get("streamError") or ""))
    if status == 401:
        raise AuthExpiredError(
            f"WebChannel {stage} returned HTTP 401: {detail}",
            status=401,
            route="agent:webchannel",
            charged="no",
            next_action="reauth",
        )
    if status == 403 or "PUBLIC_ERROR_UNUSUAL_ACTIVITY" in detail:
        is_init = stage == "init" and not fwd_sent
        raise unusual_activity_refusal(
            f"WebChannel {stage} returned HTTP {status or 403}: {detail}",
            route="agent:webchannel",
            charged="no" if is_init else "maybe",
            next_action="wait" if is_init else "reconcile",
        )
    if status == 429:
        err = RateLimitError(
            f"WebChannel {stage} returned HTTP 429: {detail}",
            status=429,
            route="agent:webchannel",
            charged="no",
        )
        err.next_action = "wait"
        err.retryable = False
        raise err
    if fwd_sent and (not raw.get("turnDone") or raw.get("streamError")):
        log.warning(
            "lumen.agent_chat.stream_dropped_recovering",
            status=status,
            stream_error=detail[:160],
        )
        return True
    raise FlowApiError(
        f"Flow Agent WebChannel {stage} failed (HTTP {status}): {detail}",
        status=status or None,
        route="agent:webchannel",
        charged="maybe" if (stage == "stream" or fwd_sent) else "no",
        next_action="reconcile" if (stage == "stream" or fwd_sent) else "none",
        retryable=False,
    )


def _decode_stream_fallback_turn(
    project_id: str,
    thread_id: str,
    turn_number: int,
    user_message: list[Any],
    wc_result: dict[str, Any],
) -> lumen_agent_threads.AgentTurn:
    """Decode live WebChannel events through ``lumen_agent_threads.parse_thread_detail``."""
    raw_events = wc_result.get("events")
    events: list[Any] = cast("list[Any]", raw_events) if isinstance(raw_events, list) else []
    raw_perms = wc_result.get("permDecisions")
    perm_decisions: list[Any] | None = (
        cast("list[Any]", raw_perms) if isinstance(raw_perms, list) else None
    )
    turn_id = wc_result.get("turnId") if isinstance(wc_result.get("turnId"), str) else None
    state_code = 2 if wc_result.get("turnDone") else 1
    synthetic: list[Any] = [
        [thread_id, ["", None, None, None, 1]],
        [[user_message, [], events, perm_decisions, state_code, turn_id]],
    ]
    detail = lumen_agent_threads.parse_thread_detail(project_id, synthetic)
    turn = detail.turns[0]
    return lumen_agent_threads.AgentTurn(
        turn_index=turn_number,
        turn_id=turn.turn_id,
        state=turn.state,
        user_text=turn.user_text,
        assistant_text=turn.assistant_text,
        references=turn.references,
        outputs=turn.outputs,
        permissions=turn.permissions,
        actions=turn.actions,
        error_code=turn.error_code,
        started_at=turn.started_at,
        completed_at=turn.completed_at,
    )


_TERMINAL_OUTPUT_STATUSES = frozenset({
    "success", "failed", "canceled", "cancelled", "completed", "error",
})
_GN0BRE_BACKOFF_SCHEDULE_S = (5.0, 8.0, 12.0, 15.0)


async def _read_authoritative_turn(
    page: Page,
    project_id: str,
    thread_id: str,
    *,
    expected_turn_number: int,
    expected_turn_id: str | None,
    settle_timeout_s: float = _GN0BRE_SETTLE_TIMEOUT_S,
    poll_s: float = _GN0BRE_POLL_S,
    expected_output_count: int | None = None,
    progressive_backoff: bool = False,
) -> lumen_agent_threads.AgentTurn | None:
    source_path = f"/project/{project_id}"
    deadline = time.monotonic() + max(0.0, settle_timeout_s)
    best: lumen_agent_threads.AgentTurn | None = None
    prev_terminal_ids: tuple[str, ...] | None = None
    poll_idx = 0
    while True:
        try:
            raw = await _page_rpc(
                page,
                lumen_agent_threads.GET_THREAD_RPC,
                lumen_agent_threads.build_get_thread_payload(thread_id),
                source_path=source_path,
                target_label=f"Agent thread {thread_id!r}",
            )
            detail = lumen_agent_threads.parse_thread_detail(project_id, raw)
            match = _select_turn(detail.turns, expected_turn_number, expected_turn_id)
            if match is not None:
                best = match
                if match.state in ("completed", "error", "cancelled", "awaiting_input"):
                    return match
                if (
                    expected_output_count
                    and expected_output_count >= 1
                    and match.state == "in_progress"
                ):
                    terminal_ids = tuple(
                        o.media_id or str(idx)
                        for idx, o in enumerate(match.outputs)
                        if str(getattr(o, "status", "") or "").lower() in _TERMINAL_OUTPUT_STATUSES
                    )
                    if len(terminal_ids) >= expected_output_count:
                        if prev_terminal_ids == terminal_ids:
                            return match
                        prev_terminal_ids = terminal_ids
                    else:
                        prev_terminal_ids = None
        except FlowApiError as exc:
            if exc.code != _GRPC_NOT_FOUND:
                raise
        if time.monotonic() >= deadline:
            return best
        if progressive_backoff:
            idx_b = min(poll_idx, len(_GN0BRE_BACKOFF_SCHEDULE_S) - 1)
            step_delay = _GN0BRE_BACKOFF_SCHEDULE_S[idx_b]
        else:
            step_delay = poll_s
        poll_idx += 1
        await asyncio.sleep(step_delay)


def _select_turn(
    turns: Sequence[lumen_agent_threads.AgentTurn],
    expected_turn_number: int,
    expected_turn_id: str | None,
) -> lumen_agent_threads.AgentTurn | None:
    if expected_turn_id:
        for turn in turns:
            if turn.turn_id == expected_turn_id:
                return turn
    if len(turns) >= expected_turn_number:
        return turns[expected_turn_number - 1]
    return turns[-1] if turns else None


async def _read_after_snapshot(
    page: Page,
    project_id: str,
    before: WorkspaceSnapshot,
    *,
    turn: lumen_agent_threads.AgentTurn,
    exclude_added_media_ids: frozenset[str],
) -> tuple[WorkspaceSnapshot, WorkspaceDiff]:
    source_path = f"/project/{project_id}"
    expected_media = {out.media_id for out in turn.outputs if out.status == "success"}
    expect_mutation = bool(expected_media or turn.actions)
    deadline = time.monotonic() + (_ZZL0ZE_SETTLE_TIMEOUT_S if expect_mutation else 0.0)

    while True:
        raw_after = await _page_rpc(
            page,
            lumen_media.PROJECT_READ_RPC,
            lumen_media.build_project_read_payload(project_id),
            source_path=source_path,
            target_label=f"Project {project_id!r}",
        )
        after = WorkspaceSnapshot.from_zzl0ze(project_id, raw_after)
        diff = compute_workspace_diff(
            before, after, exclude_added_media_ids=exclude_added_media_ids
        )
        if not expect_mutation:
            return after, diff
        after_ids = set(after.media_by_id())
        media_ready = expected_media.issubset(after_ids)
        actions_ready = (not turn.actions) or diff.has_changes
        if media_ready and actions_ready:
            return after, diff
        if time.monotonic() >= deadline:
            return after, diff
        await asyncio.sleep(_ZZL0ZE_POLL_S)


def _resolve_turn_status(
    turn: lumen_agent_threads.AgentTurn,
    *,
    permissions: tuple[lumen_agent_threads.AgentPermissionRequest, ...],
    refused_permission_ids: frozenset[str],
) -> tuple[AgentSayStatus, tuple[lumen_agent_threads.AgentPermissionRequest, ...]]:
    refused = tuple(p for p in permissions if p.permission_id in refused_permission_ids)
    if refused:
        return "awaiting_approval", refused
    unanswered = tuple(p for p in permissions if p.approved is None and not p.expired)
    if unanswered:
        return "awaiting_approval", unanswered
    if turn.state == "error" or turn.error_code is not None:
        return "error", ()
    if turn.state == "cancelled":
        return "cancelled", ()
    if turn.state == "in_progress":
        raise TransportTimeoutError(
            detail="Flow Agent turn is still in progress after wait budget",
            route="agent:webchannel",
            charged="maybe",
            next_action="reconcile",
            retryable=False,
        )
    return "completed", ()


def _collect_download_media_ids(
    turn: lumen_agent_threads.AgentTurn,
    diff: WorkspaceDiff,
) -> list[str]:
    ordered: list[str] = []
    seen: set[str] = set()
    for out in turn.outputs:
        if out.status == "success" and out.media_id not in seen:
            seen.add(out.media_id)
            ordered.append(out.media_id)
    for item in diff.added_media:
        if item.media_id not in seen:
            seen.add(item.media_id)
            ordered.append(item.media_id)
    return ordered


_WORKSPACE_COMPOSER_SELECTORS = (
    'flow-creative-agent-prompt-box [contenteditable="true"], '
    'flow-prompt-box [contenteditable="true"], '
    '[contenteditable="true"]'
)


async def _wait_for_workspace_composer(page: Page, *, timeout_s: float = 8.0) -> Any | None:
    """Wait briefly for Flow's editable composer to mount and become visible."""
    locator_fn = getattr(page, "locator", None)
    if not callable(locator_fn):
        return None
    try:
        loc = locator_fn(_WORKSPACE_COMPOSER_SELECTORS)
        comp = getattr(loc, "first", loc)
        wait_fn = getattr(comp, "wait_for", None)
        if not callable(wait_fn):
            return None
        await wait_fn(state="visible", timeout=int(timeout_s * 1000))
        return comp
    except Exception:  # noqa: BLE001 - best-effort hydration wait must never abort turn
        return None


async def _warm_human_interaction(page: Page) -> dict[str, Any]:
    """Hydrate composer, move pointer, scroll gently, focus composer, and dwell before minting."""
    meta: dict[str, Any] = {"warmed": False, "composer_focused": False}
    if os.environ.get("GFLOW_CLI_SKIP_HUMAN_WARMUP") == "1":
        return meta
    mouse = getattr(page, "mouse", None)
    if mouse is None or not hasattr(mouse, "move"):
        return meta
    try:
        composer = await _wait_for_workspace_composer(page)
        moves = random.randint(2, 3)  # noqa: S311
        for _ in range(moves):
            x = random.randint(240, 1040)  # noqa: S311
            y = random.randint(160, 560)  # noqa: S311
            await mouse.move(x, y, steps=random.randint(8, 14))  # noqa: S311
            await asyncio.sleep(random.uniform(0.2, 0.45))  # noqa: S311
        if hasattr(mouse, "wheel"):
            try:
                await mouse.wheel(0, random.randint(40, 140))  # noqa: S311
            except Exception:  # noqa: BLE001
                pass
        if composer is not None and hasattr(mouse, "click"):
            bbox_fn = getattr(composer, "bounding_box", None)
            if callable(bbox_fn):
                try:
                    box = await bbox_fn()
                    if (
                        isinstance(box, dict)
                        and float(box.get("width") or 0) > 4
                        and float(box.get("height") or 0) > 4
                    ):
                        cx = float(box["x"]) + float(box["width"]) * random.uniform(0.3, 0.7)  # noqa: S311
                        cy = float(box["y"]) + float(box["height"]) * random.uniform(0.35, 0.65)  # noqa: S311
                        await mouse.move(cx, cy, steps=random.randint(8, 14))  # noqa: S311
                        await mouse.click(cx, cy)
                        meta["composer_focused"] = True
                except Exception:  # noqa: BLE001
                    pass
        await asyncio.sleep(random.uniform(2.5, 4.5))  # noqa: S311
        meta["warmed"] = True
    except Exception as exc:  # noqa: BLE001 - warmup must never fail a generation turn
        log.debug("lumen.agent_chat.human_warmup_skipped", error=type(exc).__name__)
    return meta


async def _mint_chat_token(page: Page) -> str:
    minter = TokenMinter(page, mint_evaluate_kwargs=mint_evaluate_kwargs())
    deadline = time.monotonic() + _PAGE_READY_TIMEOUT_S
    while True:
        try:
            return await minter.mint(_RECAPTCHA_ACTION)
        except RecaptchaError as exc:
            if not exc.retryable or time.monotonic() >= deadline:
                raise
            await asyncio.sleep(0.5)


async def _outputs_have_signed_urls(
    page: Page,
    project_id: str,
    outputs: Sequence[lumen_agent_threads.AgentGeneratedOutput],
) -> bool:
    for out in outputs:
        if out.status != "success" or not out.media_id:
            continue
        try:
            raw_media = await _page_rpc(
                page,
                lumen_media.GET_MEDIA_RPC,
                lumen_media.build_get_media_payload(out.media_id),
                source_path=f"/project/{project_id}",
                target_label=f"Media {out.media_id!r}",
            )
            lumen_media.parse_get_media_response(raw_media)
        except (FlowApiError, WireFormatError):
            return False
    return True


async def _wait_for_async_outputs_ready(
    page: Page,
    project_id: str,
    thread_id: str,
    turn: lumen_agent_threads.AgentTurn,
    *,
    expected_turn_number: int,
    expected_turn_id: str | None,
    budget_s: float,
) -> lumen_agent_threads.AgentTurn:
    deadline = time.monotonic() + max(0.0, min(budget_s, _ASYNC_OUTPUT_MAX_WAIT_S))
    current = turn
    while True:
        all_terminal = all(
            out.status in ("success", "failed", "canceled") for out in current.outputs
        )
        if all_terminal and await _outputs_have_signed_urls(page, project_id, current.outputs):
            return current
        if time.monotonic() >= deadline:
            return current
        await asyncio.sleep(min(_ASYNC_OUTPUT_POLL_S, max(0.0, deadline - time.monotonic())))
        try:
            raw = await _page_rpc(
                page,
                lumen_agent_threads.GET_THREAD_RPC,
                lumen_agent_threads.build_get_thread_payload(thread_id),
                source_path=f"/project/{project_id}",
                target_label=f"Agent thread {thread_id!r}",
            )
            detail = lumen_agent_threads.parse_thread_detail(project_id, raw)
            match = _select_turn(detail.turns, expected_turn_number, expected_turn_id)
            if match is not None:
                current = match
        except FlowApiError as exc:
            if exc.code != _GRPC_NOT_FOUND:
                raise


def _collect_turn_media_ids(*turns: lumen_agent_threads.AgentTurn | None) -> list[str]:
    ordered: list[str] = []
    seen: set[str] = set()
    for turn in turns:
        if turn is None:
            continue
        for out in turn.outputs:
            if out.media_id and out.media_id not in seen:
                seen.add(out.media_id)
                ordered.append(out.media_id)
    return ordered


def _attach_timeout_context(
    exc: TransportTimeoutError,
    *,
    thread_id: str,
    media_ids: Sequence[str],
) -> TransportTimeoutError:
    if thread_id and not exc.operation_id:
        exc.operation_id = thread_id
    if media_ids:
        exc.completed_media_ids = list(media_ids)
    return exc


async def _execute_turn_on_page(
    page: Page,
    request: AgentSayRequest,
    *,
    classified_refs: Sequence[tuple[str, str | Path]],
    uploaded_by_pos: dict[int, ResolvedMediaRef],
    uploaded_media_ids: frozenset[str],
) -> AgentSayResult:
    started_at = time.monotonic()
    source_path = f"/project/{request.project_id}"
    wiz_info = await _ensure_project_page_ready(page, request.project_id)
    raw_before = await _page_rpc(
        page,
        lumen_media.PROJECT_READ_RPC,
        lumen_media.build_project_read_payload(request.project_id),
        source_path=source_path,
        target_label=f"Project {request.project_id!r}",
    )
    before = WorkspaceSnapshot.from_zzl0ze(request.project_id, raw_before)

    resolved_col_id: str | None = None
    if request.collection_id:
        col = lumen_collections.resolve_collection_ref(
            before.collections, request.collection_id, project_id=request.project_id
        )
        resolved_col_id = col.collection_id

    explicit_chars = [
        resolve_character_reference(before.characters, sel, project_id=request.project_id)
        for sel in request.characters
    ]
    resolved_refs = await _resolve_all_refs(
        page, request.project_id, classified_refs, uploaded_by_pos, before
    )
    segments, attached_media, attached_chars = parse_prompt_mentions(
        request.prompt,
        media_refs=resolved_refs,
        available_characters=before.characters,
        explicit_characters=explicit_chars,
    )
    user_message = build_user_message_payload(
        segments, media_refs=attached_media, character_refs=attached_chars
    )

    if request.thread_id:
        thread_id, turn_number = await _verify_existing_thread(
            page, request.project_id, request.thread_id
        )
    else:
        thread_id, turn_number = str(uuid.uuid4()), 1

    warmup_meta = await _warm_human_interaction(page)
    recaptcha_token = await _mint_chat_token(page)
    auth_header = await _build_sapisid_auth_header(page)
    payload = build_agent_turn_payload(
        thread_id,
        request.project_id,
        user_message,
        recaptcha_token=recaptcha_token,
        turn_number=turn_number,
        collection_id=resolved_col_id,
    )

    host = str(wiz_info.get("host") or _DEFAULT_WEBCHANNEL_HOST).rstrip("/")
    wc_raw = cast(
        "dict[str, Any]",
        await page.evaluate(
            _WEBCHANNEL_TURN_JS,
            {
                "baseUrl": f"{host}{_WEBCHANNEL_PATH}",
                "authHeader": auth_header,
                "apiKey": str(wiz_info.get("apiKey") or ""),
                "authUser": str(wiz_info.get("authUser") or "0"),
                "serverToken": str(wiz_info.get("serverToken") or ""),
                "payloadJson": payload,
                "timeoutMs": int(request.timeout_s * 1000),
                "approveSpend": request.approve_spend,
                "maxCredits": request.max_credits,
            },
        ),
    )
    stream_timed_out = bool(wc_raw.get("timedOut"))
    try:
        if stream_timed_out:
            _raise_for_sm_refusals(wc_raw)
            dropped_stream = True
        else:
            dropped_stream = _raise_for_webchannel_failure(wc_raw, timeout_s=request.timeout_s)
    except WafRejectionError:
        log.warning(
            "lumen.agent_chat.waf_refusal",
            composer_focused=bool(warmup_meta.get("composer_focused")),
            nav_elapsed_s=round(time.monotonic() - started_at, 2),
        )
        raise
    elapsed_s = time.monotonic() - started_at
    remaining_s = max(0.0, request.timeout_s - elapsed_s)
    if stream_timed_out:
        settle_s = 8.0
    else:
        settle_s = remaining_s if dropped_stream else _GN0BRE_SETTLE_TIMEOUT_S

    stream_turn = _decode_stream_fallback_turn(
        request.project_id, thread_id, turn_number, user_message, wc_raw
    )
    auth_turn = await _read_authoritative_turn(
        page,
        request.project_id,
        thread_id,
        expected_turn_number=turn_number,
        expected_turn_id=stream_turn.turn_id,
        settle_timeout_s=settle_s,
        poll_s=2.0 if stream_timed_out else (5.0 if dropped_stream else _GN0BRE_POLL_S),
        expected_output_count=request.expected_outputs,
        progressive_backoff=dropped_stream and not stream_timed_out,
    )
    final_turn = auth_turn or stream_turn
    if stream_timed_out and final_turn.state not in (
        "completed",
        "error",
        "cancelled",
        "awaiting_input",
    ):
        raise _attach_timeout_context(
            TransportTimeoutError(
                detail=f"Flow Agent chat turn timed out after {request.timeout_s:.0f}s",
                route="agent:webchannel",
                charged="maybe",
                next_action="reconcile",
                retryable=False,
            ),
            thread_id=thread_id,
            media_ids=_collect_turn_media_ids(auth_turn, stream_turn),
        )
    if request.download_dir is not None and any(
        out.status in ("pending", "scheduled") or out.media_type == "video"
        for out in final_turn.outputs
    ):
        rem_async = max(0.0, request.timeout_s - (time.monotonic() - started_at))
        final_turn = await _wait_for_async_outputs_ready(
            page,
            request.project_id,
            thread_id,
            final_turn,
            expected_turn_number=turn_number,
            expected_turn_id=final_turn.turn_id or stream_turn.turn_id,
            budget_s=rem_async,
        )
    _after, diff = await _read_after_snapshot(
        page,
        request.project_id,
        before,
        turn=final_turn,
        exclude_added_media_ids=uploaded_media_ids,
    )
    raw_refused = wc_raw.get("refusedPermissionIds")
    refused_list = cast("list[Any]", raw_refused) if isinstance(raw_refused, list) else []
    refused_ids = frozenset(pid for pid in refused_list if isinstance(pid, str))
    effective_perms = final_turn.permissions or stream_turn.permissions
    try:
        status, pending_perms = _resolve_turn_status(
            final_turn, permissions=effective_perms, refused_permission_ids=refused_ids
        )
    except TransportTimeoutError as exc:
        raise _attach_timeout_context(
            exc,
            thread_id=thread_id,
            media_ids=_collect_turn_media_ids(final_turn, stream_turn),
        ) from exc
    credits_approved = int(wc_raw.get("creditsApproved") or 0)

    return AgentSayResult(
        project_id=request.project_id,
        thread_id=thread_id,
        turn_id=final_turn.turn_id or stream_turn.turn_id,
        turn_state=final_turn.state,
        status=status,
        assistant_text=final_turn.assistant_text or stream_turn.assistant_text,
        outputs=final_turn.outputs or stream_turn.outputs,
        actions=final_turn.actions or stream_turn.actions,
        pending_permissions=pending_perms,
        permissions=effective_perms,
        workspace_diff=diff,
        downloaded_paths=(),
        credits_approved=credits_approved,
    )


async def _download_turn_outputs(
    profile_dir: Path,
    project_id: str,
    media_ids: Sequence[str],
    download_dir: Path,
    *,
    settings: Settings | None,
    active_page: Page | None = None,
) -> tuple[Path, ...]:
    if not media_ids:
        return ()
    target_dir = download_dir.expanduser()
    target_dir.mkdir(parents=True, exist_ok=True)
    paths: list[Path] = []
    for mid in media_ids:
        dl = await lumen_media.download_remote_media(
            profile_dir,
            mid,
            project_id,
            out=target_dir,
            settings=settings,
            active_page=active_page,
        )
        paths.append(dl.path)
    return tuple(paths)


# ---------------------------------------------------------------------------
# Public module-level entry point
# ---------------------------------------------------------------------------


async def _run_download_for_result(
    profile_dir: Path,
    request: AgentSayRequest,
    result: AgentSayResult,
    *,
    settings: Settings,
    active_page: Page | None = None,
) -> AgentSayResult:
    if request.download_dir is None:
        return result
    target_ids = _collect_download_media_ids(
        lumen_agent_threads.AgentTurn(turn_index=1, outputs=result.outputs),
        result.workspace_diff,
    )
    try:
        downloaded = await _download_turn_outputs(
            profile_dir,
            request.project_id,
            target_ids,
            request.download_dir,
            settings=settings,
            active_page=active_page,
        )
    except GFlowError as exc:
        exc.completed_media_ids = list(target_ids)
        exc.charged = "yes" if result.credits_approved > 0 else "no"
        exc.next_action = "reconcile"
        exc.retryable = False
        raise
    return AgentSayResult(
        project_id=result.project_id,
        thread_id=result.thread_id,
        turn_id=result.turn_id,
        turn_state=result.turn_state,
        status=result.status,
        assistant_text=result.assistant_text,
        outputs=result.outputs,
        actions=result.actions,
        pending_permissions=result.pending_permissions,
        permissions=result.permissions,
        workspace_diff=result.workspace_diff,
        downloaded_paths=downloaded,
        credits_approved=result.credits_approved,
    )


async def _say_with_open_client(
    client: FlowApiClient,
    profile_dir: Path,
    request: AgentSayRequest,
    *,
    classified_refs: Sequence[tuple[str, str | Path]],
    settings: Settings,
    active_page: Page | None = None,
    download_outputs: bool = True,
) -> AgentSayResult:
    uploaded_by_pos, uploaded_media_ids = await _upload_local_refs(
        client, request.project_id, classified_refs
    )
    owns_page = active_page is None
    page = active_page if active_page is not None else await client._checkout_page()  # noqa: SLF001  # pyright: ignore[reportPrivateUsage]
    was_panel_open, was_chip_pressed = await _capture_panel_state(page)
    try:
        result = await _execute_turn_on_page(
            page,
            request,
            classified_refs=classified_refs,
            uploaded_by_pos=uploaded_by_pos,
            uploaded_media_ids=uploaded_media_ids,
        )
        if download_outputs and request.download_dir is not None:
            result = await _run_download_for_result(
                profile_dir, request, result, settings=settings, active_page=page
            )
    finally:
        await _restore_panel_state(
            page,
            was_panel_open=was_panel_open,
            was_chip_pressed=was_chip_pressed,
        )
        if owns_page:
            client._checkin_page(page)  # noqa: SLF001  # pyright: ignore[reportPrivateUsage]
    return result


# This is made by Lumen.
async def say_agent(
    profile_dir: Path,
    request: AgentSayRequest,
    *,
    settings: Settings | None = None,
    active_client: FlowApiClient | None = None,
    active_page: Page | None = None,
) -> AgentSayResult:
    """Execute one Flow Agent chat turn on ``flow.google.com``."""
    if not request.prompt.strip():
        raise ConfigurationError(detail="PROMPT must not be empty or blank.")
    try:
        validate_spend_options(
            approve_spend=request.approve_spend,
            max_credits=request.max_credits,
        )
    except ValueError as exc:
        raise ConfigurationError(detail=_lumen_wire.redact_error_text(str(exc))) from exc

    classified_refs = await _classify_refs(request.refs)
    resolved_settings = settings or get_settings()

    if active_client is not None:
        # Caller holds FlowApiClient's ProfileLease; return undownloaded so caller
        # downloads after closing the client (avoids nested exit-11 ProfileLease lock).
        return await _say_with_open_client(
            active_client,
            profile_dir,
            request,
            classified_refs=classified_refs,
            settings=resolved_settings,
            active_page=active_page,
            download_outputs=False,
        )

    async with FlowApiClient(profile_dir=profile_dir, settings=resolved_settings) as client:
        return await _say_with_open_client(
            client,
            profile_dir,
            request,
            classified_refs=classified_refs,
            settings=resolved_settings,
            active_page=active_page,
            download_outputs=True,
        )
