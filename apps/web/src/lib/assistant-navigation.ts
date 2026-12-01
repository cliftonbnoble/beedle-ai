"use client";

import { useCallback, useSyncExternalStore } from "react";
import { useRouter, useSearchParams } from "next/navigation";
import { protectedAssistant } from "./deployment";

export function assistantChatHref(thread?: string) {
  const params = thread ? new URLSearchParams({ thread }) : new URLSearchParams({ new: "1" });
  return `/case-assistant${protectedAssistant ? "#" : "?"}${params}`;
}

function subscribeToHash(listener: () => void) {
  if (!protectedAssistant) return () => {};
  window.addEventListener("hashchange", listener);
  return () => window.removeEventListener("hashchange", listener);
}

const currentHash = () => protectedAssistant ? window.location.hash : "";
const serverHash = () => "";

export function useAssistantNavigation() {
  const router = useRouter();
  const search = useSearchParams();
  const hash = useSyncExternalStore(subscribeToHash, currentHash, serverHash);
  const params = protectedAssistant ? new URLSearchParams(hash.slice(1)) : search;
  const navigate = useCallback((thread?: string, replace = false) => {
    const href = assistantChatHref(thread);
    if (!protectedAssistant) {
      if (replace) router.replace(href, { scroll: false });
      else router.push(href);
      return;
    }
    if (href === window.location.pathname + window.location.hash) return;
    if (replace) {
      window.history.replaceState(null, "", href);
      window.dispatchEvent(new Event("hashchange"));
    } else {
      window.location.hash = href.slice(href.indexOf("#") + 1);
    }
  }, [router]);
  return { params, navigate };
}
