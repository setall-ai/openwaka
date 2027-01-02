import { db, conversationFilePrefix, fileScopePrefix, mayTakeOver, ObjectTooLargeError, sha256Hex, tables } from "@waka/db";
import { and, eq, gt, isNotNull, isNull, or, sql } from "drizzle-orm";

import { authBaseURL } from "../auth/origin";
import { chatMediaType } from "@waka/protocol/chat-media";
import { CHAT_UPLOAD_MAX_BYTES } from "@waka/protocol/chat-upload-limits";
import { workspaceBlobStore } from "./blob-runtime";
import { chatUploadKey, chatUploadUrl } from "./chat-upload";

export function chatFileKey(orgId: string, userId: string, hash: string, filename: string) {
  return fileScopePrefix({ kind: "user", organizationId: orgId, userId }) + `workspace/outputs/shared/${hash}/${filename}`;
}

function chatFileUrl(orgId: string, hash: string, filename: string) {
  return new URL(`/api/orgs/${encodeURIComponent(orgId)}/files/${hash}/${encodeURIComponent(filename)}`, authBaseURL());
}

export async function shareChatFile(orgId: string, userId: string, file: { filename: string; data: Buffer }) {
  const filename = file.filename.replace(/[/\\\p{Cc}]/gu, "_");
  const hash = sha256Hex(file.data);
  await workspaceBlobStore().objects().put(chatFileKey(orgId, userId, hash, filename), file.data);
  return { filename, url: chatFileUrl(orgId, hash, filename).href };
}

export async function shareConversationFile(orgId: string, chatId: string, file: { filename: string; data: Uint8Array }) {
  const filename = file.filename.replace(/[/\\\p{Cc}]/gu, "_");
  const hash = sha256Hex(Buffer.from(file.data));
  await workspaceBlobStore().objects().put(conversationFilePrefix(orgId, chatId) + hash + "/" + filename, file.data);
  const url = chatFileUrl(orgId, hash, filename);
  url.searchParams.set("chat", chatId);
  return { filename, url: url.href };
}

/** Whoever reads the conversation of a goal opens every file in it: the owner, the people they added, the team while the goal is open to it, and an admin who may take it over. */
async function conversationReader(orgId: string, userId: string, chatId: string) {
  const { chat, chatParticipant: grant, goal, member } = tables;
  const [reader] = await db.select({ threadId: chat.channelId, ownerId: goal.ownerUserId }).from(chat)
    .innerJoin(goal, eq(goal.chatId, chat.id))
    .innerJoin(member, and(eq(member.organizationId, orgId), eq(member.userId, userId)))
    .leftJoin(grant, and(eq(grant.chatId, chat.id), eq(grant.memberId, member.id)))
    .where(and(eq(chat.organizationId, orgId), eq(chat.platform, "web"), eq(chat.id, chatId),
      or(and(eq(chat.threadRootId, member.id), eq(goal.ownerUserId, userId)), isNotNull(grant.memberId), eq(goal.visibility, "org"), mayTakeOver({ organizationId: orgId, userId }))));
  return reader;
}

/** What Waka wrote in a conversation that still shows, as the stored JSON. */
const replies = (threadId: string) => {
  const { chatStateLists: lists } = tables;
  return and(eq(lists.keyPrefix, "web"), eq(lists.listKey, "msg-history:" + threadId),
    or(isNull(lists.expiresAt), gt(lists.expiresAt, new Date())), sql`${lists.value}::jsonb #>> '{author,isMe}' = 'true'`);
};
const uploadsIn = (threadId: string) => sql`FROM chat_state_cache WHERE key_prefix = 'web' AND cache_key LIKE 'uploads:%'
  AND right(cache_key, ${threadId.length + 1}) = ${":" + threadId} AND (expires_at IS NULL OR expires_at > now())`;

/** The key of a file that Waka sent in a goal. One it sent while nobody else was in the goal is in the owner's folder, and its link in the conversation is enough to open it. */
export async function conversationFileKey(orgId: string, userId: string, chatId: string, hash: string, filename: string) {
  const reader = await conversationReader(orgId, userId, chatId);
  if (!reader) return null;
  const key = conversationFilePrefix(orgId, chatId) + hash + "/" + filename;
  if (await workspaceBlobStore().objects().head(key)) return key;
  const linked = reader.ownerId && await db.$count(tables.chatStateLists,
    and(replies(reader.threadId), sql`strpos(${tables.chatStateLists.value}, ${chatFileUrl(orgId, hash, filename).pathname}) > 0`));
  return linked ? chatFileKey(orgId, reader.ownerId!, hash, filename) : null;
}

/** The key of a file that the owner attached in a goal while nobody else was in it. The server records every attachment. `own`: it is the reader's own workspace file. */
export async function conversationUploadKey(orgId: string, userId: string, chatId: string, hash: string, filename: string) {
  const reader = await conversationReader(orgId, userId, chatId);
  if (!reader) return null;
  const key = conversationFilePrefix(orgId, chatId) + hash + "/" + filename;
  if (await workspaceBlobStore().objects().head(key)) return { key, own: false };
  const shown = await db.execute(sql`SELECT 1 ${uploadsIn(reader.threadId)}
    AND value::jsonb @> ${JSON.stringify([{ url: chatUploadUrl(orgId, hash, filename) }])}::jsonb`, "objects");
  return shown.length && reader.ownerId ? { key: chatUploadKey(orgId, reader.ownerId, hash, filename), own: reader.ownerId === userId } : null;
}

/** Before a goal changes its owner: copy what its conversation shows out of the old owner's folder, where the new one cannot read. */
export async function keepConversationFiles(orgId: string, ownerId: string, chatId: string, threadId: string) {
  const [sent, attached] = await Promise.all([
    db.select({ value: tables.chatStateLists.value }).from(tables.chatStateLists).where(replies(threadId)),
    db.execute<{ value: string }>(sql`SELECT value ${uploadsIn(threadId)}`, "objects"),
  ]);
  const links = new Map([...sent, ...attached].flatMap(({ value }) =>
    [...value.matchAll(/\/api\/orgs\/([^/"?#]+)\/(files|uploads)\/([a-f0-9]{64}|[a-f0-9]{24})\/([^/?#"\\)\s]+)/g)].map(link => [link[0], link] as const)));
  for (const [, org, kind, hash, name] of links.values()) {
    if (decodeURIComponent(org!) !== orgId) continue;
    const filename = decodeURIComponent(name!);
    const from = (kind === "files" ? chatFileKey : chatUploadKey)(orgId, ownerId, hash!, filename);
    if (!from) continue;
    const { status } = await workspaceBlobStore().objects().copy(from,
      conversationFilePrefix(orgId, chatId) + hash + "/" + filename);
    if (status !== "copied") console.warn("A file of a goal could not move to its new owner", { status });
  }
}

/**
 * A single `bytes=` range as inclusive offsets. null means serve the whole file (a header this route does not
 * understand, or several ranges); "unsatisfiable" means it starts past the end.
 */
export function byteRange(header: string, size: number): [number, number] | "unsatisfiable" | null {
  const match = /^bytes=(\d*)-(\d*)$/.exec(header.trim());
  if (!match || (!match[1] && !match[2])) return null;
  if (!match[1]) {
    const suffix = Number(match[2]);
    if (!suffix) return "unsatisfiable";
    return size ? [Math.max(0, size - suffix), size - 1] : "unsatisfiable";
  }
  const start = Number(match[1]);
  const end = match[2] ? Math.min(Number(match[2]), size - 1) : size - 1;
  if (start >= size) return "unsatisfiable";
  if (end < start) return null;
  return [start, end];
}

/** Headers for a member's private file: raster images and videos are shown in the chat page, everything else downloads. */
function chatFileHeaders(filename: string, attachment = false): Record<string, string> {
  const name = encodeURIComponent(filename).replace(/['()*]/g, c => "%" + c.charCodeAt(0).toString(16).toUpperCase());
  const media = attachment ? null : chatMediaType(filename);
  return {
    "cache-control": "private, no-store",
    "content-type": media?.contentType ?? "application/octet-stream",
    "content-disposition": `${media ? "inline" : "attachment"}; filename*=UTF-8''${name}`,
    "x-content-type-options": "nosniff",
    ...(media && { "accept-ranges": "bytes" }),
  };
}

/**
 * A member's private file, streamed from object storage. Media answers a single byte range and reads only that range:
 * browsers fetch video in ranges to seek, and Safari plays nothing without them. Null when there is no such file, or
 * when its SHA-256 does not start with `digest`.
 */
export async function memberFileResponse(request: Request, key: string, filename: string, digest?: string, attachment = false): Promise<Response | null> {
  const objects = workspaceBlobStore().objects();
  const headers = chatFileHeaders(filename, attachment);
  const rangeHeader = headers["accept-ranges"] ? request.headers.get("range") : null;
  let checked: string | undefined;
  if (digest) {
    const file = await objects.get(key, request.signal, undefined, CHAT_UPLOAD_MAX_BYTES).catch((error: unknown) => {
      if (error instanceof ObjectTooLargeError) return null;
      throw error;
    });
    if (!file || !sha256Hex(file.bytes).startsWith(digest)) return null;
    checked = file.meta.etag;
  }
  // The size a range was computed for belongs to one version. A file replaced in between is looked up once more.
  for (let attempt = 0; rangeHeader && attempt < 2; attempt++) {
    const meta = await objects.head(key);
    if (!meta) return null;
    const span = byteRange(rangeHeader, meta.size);
    if (span === "unsatisfiable") {
      return new Response(null, { status: 416, headers: { ...headers, "content-range": `bytes */${meta.size}` } });
    }
    if (!span) break;
    const [start, end] = span;
    const file = await objects.openStream(key, request.signal, { range: { start, end }, ifMatch: checked ?? (meta.etag || undefined) });
    if (file) {
      return new Response(file.body, { status: 206, headers: {
        ...headers, "content-range": `bytes ${start}-${end}/${meta.size}`, "content-length": String(end - start + 1),
      } });
    }
    if (attempt === 1) return null;
  }
  const file = await objects.openStream(key, request.signal, { ifMatch: checked });
  if (!file) return null;
  if (file.size !== undefined) headers["content-length"] = String(file.size);
  return new Response(file.body, { headers });
}
