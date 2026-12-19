'use client';
import { useSyncExternalStore } from 'react';
import { AssistantLiveStore, emptyAssistantSnapshot } from './assistant-live-store';
import { privateOperator, privateWorkspace } from '../lib/deployment';
import { activeWorkspace, rememberHistory } from '../lib/workspace-session';
import { SealedThreads, sealedDatabaseName } from './assistant-sealed-threads';
import { AssistantThreadDatabase, TemporaryThreads, assistantDatabaseName } from './assistant-thread-database';
import { assistantStorageKey, createEmptyThread } from './assistant-thread-store';
let instance: AssistantLiveStore | undefined;
let release: (() => void) | undefined;
export function disposeAssistantStore() {
    release?.();
    release = undefined;
    instance = undefined;
}
export function browserAssistantStore() {
    if (!instance) {
        const scope = privateWorkspace || privateOperator ? ':' + activeWorkspace().account : '';
        if (privateOperator || (privateWorkspace && !rememberHistory())) {
            const memory = new TemporaryThreads();
            const store = new AssistantLiveStore(memory);
            instance = store;
            release = () => { store.dispose(); memory.close(); };
            void store.start();
            return store;
        }
        const controller = new AbortController();
        const options = {signal: controller.signal};
        const channelName = (privateWorkspace ? sealedDatabaseName : assistantDatabaseName) + scope;
        const notificationKey = (privateWorkspace ? 'beedle-private-notify-v1' : 'beedle-assistant-notify-v2') + scope;
        const db = privateWorkspace ? new SealedThreads(activeWorkspace().account) : new AssistantThreadDatabase();
        const writer = crypto.randomUUID();
        let channel: BroadcastChannel | undefined;
        try {
            channel = new BroadcastChannel(channelName);
        }
        catch { /* Storage events/visibility provide sync fallback. */ }
        const store = new AssistantLiveStore(db, () => privateWorkspace ? null : window.localStorage.getItem(assistantStorageKey), record => {
            const notification = { version: 2, writer, id: record.id, revision: record.revision };
            try {
                channel?.postMessage(notification);
            }
            catch { /* Durable commit already succeeded. */ }
            try {
                window.localStorage.setItem(notificationKey, JSON.stringify(notification));
            }
            catch { /* Broadcast/visibility still work. */ }
        });
        const receive = (value: unknown) => {
            if (!value || typeof value !== 'object')
                return;
            const message = value as Record<string, unknown>;
            if (message.version === 2 && message.writer !== writer && typeof message.id === 'string' && message.id.length <= 200 && Number.isSafeInteger(message.revision))
                void store.refresh(message.id);
        };
        if (channel)
            channel.onmessage = event => receive(event.data);
        window.addEventListener('storage', event => { if (event.key === notificationKey && event.newValue) {
            try {
                receive(JSON.parse(event.newValue));
            }
            catch { /* Ignore malformed notifications. */ }
        } }, options);
        document.addEventListener('visibilitychange', () => { if (document.visibilityState === 'visible')
            void store.refresh();
        else
            void store.flush(); }, options);
        window.addEventListener('pagehide', () => { void store.flush(); }, options);
        release = () => {
            controller.abort();
            channel?.close();
            store.dispose();
            db.close();
        };
        instance = store;
        void store.start();
    }
    return instance;
}
const subscribe = (listener: () => void) => browserAssistantStore().subscribe(listener);
const getSnapshot = () => typeof window === 'undefined' ? emptyAssistantSnapshot : browserAssistantStore().snapshot();
export function useAssistantThreads() { return useSyncExternalStore(subscribe, getSnapshot, () => emptyAssistantSnapshot); }
export function newAssistantThread(indexCodes: string[] = []) { return browserAssistantStore().add(createEmptyThread(indexCodes)); }
