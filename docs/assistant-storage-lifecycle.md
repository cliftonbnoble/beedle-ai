# Assistant history and browser storage

Assistant keeps chat history in the current browser profile and on the current site origin. The `/case-assistant` link opens the latest saved chat or starts one when history is empty. The sidebar lists saved chats and offers New chat and Delete controls. On narrower screens, Chat history expands the list. The Assistant API receives the bounded messages and case references needed for the current question. Reopening a chat loads its transcript from the browser.

The chat page and sidebar subscribe to one `AssistantLiveStore` in each window. Pending placeholders and typing flags remain live until their request or presentation completes. A saved pending turn contains the question and an interruption marker. A response finds its own pending message by ID, including after a conflict copy moves to a new thread ID. A late response to a deleted chat is discarded. Failed exchanges remain visible in their original chat. A subsequent request uses the preceding accepted research context. Unsent drafts are kept per chat while the Assistant page stays open.

## Durable records and concurrent tabs

The native IndexedDB database `beedle-assistant-v2` contains version-2 per-thread records, monotonic revisions, deletion tombstones, capacity accounting and small transaction receipts. An atomic read/write transaction reads the latest thread and three-way merges against the writer's captured base. Independent filter changes merge. Competing transcript changes or different edits to the same field retain the local branch as a new chat and preserve the remote branch. The UI explains the recovery and follows the local pending request into its copy. Another tab deleting a chat while this tab has unsaved/in-flight work similarly preserves a local copy. Explicit local deletion wins over an obsolete failed write; tombstones prevent stale legacy data from reappearing.

BroadcastChannel messages and small storage-event notifications carry only thread ID/revision/writer, without transcript text. The receiver rereads that durable record and merges it with its own live work. Visibility changes reconcile missed notifications. Notifications from the originating window never normalize its live state. Storage events are a fallback, not the data store or the authority for revision ordering.

A save uses an operation ID. If the transaction commits but its acknowledgment is lost, retry reconciles that operation before refreshing remote state. Receipts retain the most recent 2,000 operations, with bounded cleanup of at most 25 per write. They hold IDs/revisions, not another full transcript. This gives a bounded retry window; a very old uncertain write whose receipt has been pruned may require a conflict copy rather than claiming indefinite exactly-once delivery.

## Limits and failures

Only changed threads are serialized. Writes debounce for 300 ms with a 2-second maximum delay and process at most 25 dirty records per pass; typing completion with no durable change produces no extra write. Deletions run first so they can free capacity after a quota failure. Logical JSON limits are 8 MiB per thread, 32 MiB across active threads, 500 active threads and 10,000 retained record IDs including tombstones. Browser-specific physical quotas may be lower. No old conversation is silently evicted to meet a limit.

Failures to open, read or write storage show a warning. Live questions, answers and filter state remain in the current tab. Retry saving reconciles revisions and uncertain writes.

Unsaved changes can be lost if the browser closes before the transaction commits. Keep the tab open while saving or retrying. Page-hide and visibility flushing are best effort. Browser profile settings and storage eviction can affect retention.

## Legacy migration and retention

The old `beedle-assistant-threads-v1` array is read once at startup and migrated per thread into the versioned store. Existing records/tombstones take precedence over that old snapshot. Core thread/message shapes, bounded filters and shared assistant evidence/reference schemas are validated. M14 provenance, M15 context and M16 case references/focus survive migration. Malformed records or optional fields produce a visible warning; invalid evidence is withheld from rendering. The original v1 bytes are retained for recovery and are never overwritten by a normalized copy. A fresh `?new=1` creates one chat after hydration rather than an initial chat plus another requested chat.

Deleting a chat removes its transcript from the active list and writes a tombstone when storage succeeds. A tombstone prevents automatic migration from bringing that chat back. Conflict copies are separate chats. The old v1 snapshot still contains the original copy of any conversation migrated from it. The delete dialog describes this retention. Clearing site data removes the entire IndexedDB history, deletion tombstones, the v1 snapshot and other storage for that origin. Open tabs can still hold live state in memory, so close them when clearing site data to remove all copies kept by the browser app.

The public app and legacy operator Assistant use different origins. Older operator chats stay in that browser profile's storage for the operator site. Each browser profile and origin has its own history and site-data settings.

## Verification, release and rollback

Store regressions cover reload snapshots, migration and evidence provenance, capacity and open failures, lost acknowledgments, concurrent edits, late responses and deletion races. Browser tests exercise older chats on mobile, profile isolation, deletion and reload, dialog focus, capacity recovery, cross-tab changes and request failures. They use local synthetic provider fixtures.

A rollback to a client that reads only the v1 snapshot leaves the newer conversations in IndexedDB. Preserve the v2 database so a compatible client can reopen them. If a pending request was interrupted by closing the original tab, restate the question to send it again.
