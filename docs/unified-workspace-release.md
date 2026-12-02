# Beedle workspace release

The release brings Search, Assistant, saved conversations, and Uploads into the Beedle navigation. Astra reviews the changes and the release evidence. Sol implements and tests against the current GitHub `main`.

## Work and acceptance checks

| Area | What a visitor should be able to do | How to verify it |
| --- | --- | --- |
| Search and source review | Read results without a repeating review warning. Open the original or expand **Review status** on a decision. | Check a published provisional decision and a human-approved fixture. The status must come from the server even when the URL asks for a different scope. Check ordinary search, filters, and a cursor. |
| Assistant | Open **Assistant** in the same app, ask about a published case, follow its citation and ask a follow-up without signing in. | Exercise a case lookup, a follow-up with the same case, and a question with no matching evidence. Check that the cited original matches its release hash. When the provider is unavailable, distinguish retrieved excerpts from model-generated answers. |
| Conversations | Start a chat, reopen it from the left, and delete it. On a phone, expand the conversation list. | Reload, switch between two conversations during a pending reply, and open a second tab. Check a separate browser profile for isolation. A failed save must be visible and recoverable. |
| Uploads | Open **Uploads** in Beedle. An authorized operator can enter the existing private queue and return to the app. | Verify the public landing page, the operator sign-in boundary, the return link, and the original limit of ten Word or Markdown files per batch. Use fixtures to exercise drafts and approvals. |
| Protected release | Identify the precise revision serving the website, API, and Assistant operator. | Run the actual Pages-adapter browser suite. Merge the tested changes, release to protected preview, verify public chat and the original, then promote the same revision through the production environment. Verify the live Pages revision, cited chat, search, and 14,031 published decisions across 32 shards. |

Conversations stay in the browser profile on the site where they were created. Older conversations from the private operator site remain available there. A separate profile or device starts with its own history. [Storage and deletion details](./assistant-storage-lifecycle.md)

The public research route reads published sources. Model requests use the existing operator key and budget through an internal Worker service binding. Both chat routes share the existing limit of six model attempts per minute and twenty-four per day. Public requests also pass the existing per-client rate limit. A bounded cited-excerpt response remains available when the model allowance is exhausted. Uploads, review and publication retain their operator controls. [Cloudflare service bindings](https://developers.cloudflare.com/workers/runtime-apis/bindings/service-bindings/rpc/)

## Prompt for Sol

> Work from the current GitHub main in an isolated branch. Deliver one Beedle workspace with Search, Assistant and Uploads. Remove the repeating review notice and chat export. Let a visitor start a cited chat without signing in, return to conversations from the sidebar, and follow citations into the decision reader. Preserve saved chats, including older browser data, and keep draft review and publication behind operator access. Use the acceptance checks above. Run the actual browser flow on desktop and mobile, verify the provider budget and read-only corpus boundary, and report failures to Astra with the command and evidence. After Astra reviews the exact commit and CI passes, merge it and use the protected preview and production workflow. Verify the live revision, working search and all 14,031 published decisions before calling the release complete.
