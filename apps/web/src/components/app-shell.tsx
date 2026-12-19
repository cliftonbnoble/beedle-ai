"use client";

import Link from "next/link";
import { usePathname } from "next/navigation";
import { Suspense, type ReactNode } from "react";
import { FilePenLine, FilePlus2, Gavel, Landmark, LayoutDashboard, MessageSquare } from "lucide-react";
import { AssistantConversationSidebar } from "@/components/assistant-conversation-sidebar";
import { corpusPolicy } from "@/lib/corpus-policy";
import { WorkspaceAccount, useWorkspaceUser } from "./workspace-boundary";
import { privateWorkspace, privateUploadPortal, protectedAssistant } from "@/lib/deployment";

const uploadsHref = privateUploadPortal ? "/uploads" : "/add-decision";
const navItems = [
  { href: "/search", label: "Search", Icon: Gavel },
  { href: "/case-assistant", label: "Assistant", Icon: MessageSquare },
  ...(!corpusPolicy.readOnly ? [{ href: "/drafting", label: "Drafting", Icon: FilePenLine }] : []),
  ...(!corpusPolicy.readOnly || privateUploadPortal
    ? [{ href: uploadsHref, label: privateUploadPortal ? "Uploads" : "Add Decision", Icon: FilePlus2 }]
    : []),
  { href: "/dashboard", label: "Dashboard", Icon: LayoutDashboard }
];

export default function AppShell({ children }: { children: ReactNode }) {
  const user = useWorkspaceUser();
  const pathname = usePathname();
  const BrandLink = protectedAssistant ? "a" : Link;
  const NavigationLink = BrandLink;
  const activePath = pathname === "/add-decision" ? uploadsHref : pathname;

  return (
    <div className="app-shell">
      <aside className="app-sidebar">
        <BrandLink href="/dashboard" className="app-sidebar__brand" aria-label="Go to Beedle AI home">
          <div className="app-sidebar__crest" aria-hidden="true"><Landmark /></div>
          <p className="app-sidebar__title">Beedle AI</p>
        </BrandLink>

        <nav className="app-sidebar__nav" aria-label="Primary">
          {navItems.filter(item => !privateWorkspace || user?.operator || item.href !== uploadsHref).map(({ href, label, Icon }) => {
            const active = activePath === href || activePath.startsWith(href + "/");
            return (
              <NavigationLink key={href} href={href} aria-current={active ? "page" : undefined}
                className={`app-sidebar__link${active ? " is-active" : ""}`}>
                <span className="app-sidebar__icon" aria-hidden="true"><Icon /></span>
                <span className="app-sidebar__label">{label}</span>
              </NavigationLink>
            );
          })}
        </nav>
        <WorkspaceAccount />

        {activePath === "/case-assistant" && (
          <Suspense fallback={null}><AssistantConversationSidebar /></Suspense>
        )}
      </aside>

      <div className="app-shell__content">{children}</div>
    </div>
  );
}
