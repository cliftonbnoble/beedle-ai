"use client";

import Link from "next/link";
import { useEffect, useState } from "react";
import type { LucideIcon } from "lucide-react";
import { ArrowRight, FilePenLine, FilePlus2, ListChecks, Search, SearchCheck, Settings2, UserRoundPlus } from "lucide-react";
import { canonicalIndexCodeOptions, canonicalJudgeNames } from "@beedle/shared";
import { getDashboardSummary, type DashboardSummary } from "../lib/api";
import { StatusPill } from "./status-pill";
import { collectionCoverageText } from "../lib/collection-coverage";
import { corpusPolicy } from "../lib/corpus-policy";
import { useAssistantThreads } from "./assistant-thread-browser";
import { assistantChatHref } from "@/lib/assistant-navigation";
import { useWorkspaceUser } from "./workspace-boundary";
import { privateWorkspace, privateUploadPortal } from "../lib/deployment";

type CapabilityCard = {
  title: string;
  href: string;
  summary: string;
  accent: "blue" | "indigo" | "neutral";
  icon: LucideIcon;
};

const capabilityCards = [
  {
    title: "Search",
    href: "/search",
    summary: "Find a decision by case number, keywords, judge, or index code.",
    accent: "blue",
    icon: SearchCheck
  },
  {
    title: "Assistant",
    href: "/case-assistant",
    summary: privateWorkspace
      ? "Ask about a decision and follow citations back to the original."
      : "Ask about a decision, follow its citations, or return to a saved conversation.",
    accent: "indigo",
    icon: UserRoundPlus
  },
  {
    title: "Uploads",
    href: "/uploads",
    summary: "Open the private queue to upload decisions and review drafts.",
    accent: "neutral",
    icon: FilePlus2
  },
  {
    title: "Drafting",
    href: "/drafting",
    summary: "Prepare a draft using findings and citations.",
    accent: "neutral",
    icon: FilePenLine
  }
] satisfies CapabilityCard[];

function RecentChats() {
  const { threads, hydrated } = useAssistantThreads();
  const recent=threads.filter(thread=>thread.messages.length).slice(0,3);
  if(!hydrated || !recent.length)return null;
  return <section className="recent-chats" aria-label="Recent conversations"><h2>Continue a conversation</h2>
    {recent.map(thread=><Link key={thread.id} prefetch={false} href={assistantChatHref(thread.id)}>{thread.title} <ArrowRight size={15} aria-hidden="true"/></Link>)}
  </section>;
}

function WorkspaceCards() {
  const user = useWorkspaceUser();
  const cards = capabilityCards.filter(card =>
    (card.href !== "/uploads" || (privateUploadPortal && (!privateWorkspace || user?.operator))) &&
    (card.href !== "/drafting" || !corpusPolicy.readOnly)
  );
  return (
    <section className="capability-grid" aria-label="Workspace tools">
      {cards.map(card => (
        <article key={card.href} className={"action-card action-card--" + card.accent}>
          <div className="feature-icon" aria-hidden="true"><card.icon /></div>
          <h3>{card.title}</h3>
          <p>{card.summary}{privateWorkspace && card.href === "/case-assistant" && !user?.deviceHistory
            ? " Chats stay in this tab until it closes or your session ends."
            : ""}</p>
          <Link href={card.href} className="inline-link">Open {card.title} <ArrowRight aria-hidden="true" /></Link>
        </article>
      ))}
    </section>
  );
}

const operationalLinks = [
  { title: "Retrieval diagnostics", href: "/admin/retrieval", summary: "Inspect ranking signals, query paths, and source passages.", icon: Search },
  { title: "Ingestion review", href: "/admin/ingestion", summary: "Review staged decisions and corpus readiness metadata.", icon: ListChecks },
  { title: "Reference audit", href: "/admin/references", summary: "Check citation normalization and unresolved legal references.", icon: Settings2 },
  { title: "Manual intake shell", href: "/add-decision", summary: "See the planned upload workflow while backend wiring remains deferred.", icon: FilePlus2 }
] satisfies Array<{ title: string; href: string; summary: string; icon: LucideIcon }>;

export default function DashboardHome() {
  const [summary, setSummary] = useState<DashboardSummary | null>(null);
  const [summaryFailed, setSummaryFailed] = useState(false);

  useEffect(() => {
    let cancelled = false;

    getDashboardSummary()
      .then((result) => {
        if (!cancelled) {
          setSummary(result);
        }
      })
      .catch(() => {
        if (!cancelled) {
          setSummary(null);
          setSummaryFailed(true);
        }
      });

    return () => {
      cancelled = true;
    };
  }, []);

  return (
    <main className="page-shell page-dashboard">
      <section className="page-hero">
        <div>
          <h1 className="page-title">Dashboard</h1>
          <p className="page-copy">
            {summary?.collectionCoverage
              ? collectionCoverageText(summary.collectionCoverage)
              : corpusPolicy.readOnly ? "Search published decisions and download their originals."
              : "A single place to move between decision search, case analysis, drafting, and manual decision intake."}
          </p>
        </div>
        {!corpusPolicy.readOnly && <StatusPill label="Workspace" />}
      </section>

      {privateWorkspace && <><WorkspaceCards/><RecentChats/></>}
      <section className="hero-card dashboard-metrics">
        <div className="metric-card">
          <span className="metric-value">
            {summary ? summary.searchableDecisionCount.toLocaleString() : summaryFailed ? "—" : "…"}
          </span>
          <span className="metric-label">{summaryFailed && !summary ? "Decision count unavailable" : "Decisions searchable"}</span>
          <span className="metric-accent metric-accent--blue" />
        </div>
        <div className="metric-card">
          <span className="metric-value">{canonicalIndexCodeOptions.length.toLocaleString()}</span>
          <span className="metric-label">Index codes available</span>
          <span className="metric-accent metric-accent--azure" />
        </div>
        <div className="metric-card">
          <span className="metric-value">{canonicalJudgeNames.length.toLocaleString()}</span>
          <span className="metric-label">Judges available</span>
          <span className="metric-accent metric-accent--neutral" />
        </div>
      </section>

      {corpusPolicy.readOnly ? (
        !privateWorkspace && <WorkspaceCards />
      ) : (
      <section className="dashboard-grid">
        <div className="dashboard-main-column">
          <article className="feature-spotlight">
            <div className="feature-spotlight__content">
              <div className="feature-icon">
                <Search />
              </div>
              <h3>Decision Search</h3>
              <p>
                Search the decision corpus with a calmer interface, clearer matching language, and strong retrieval support
                behind the scenes.
              </p>
              <Link href="/search" className="inline-link">
                Launch Search
                <ArrowRight />
              </Link>
            </div>
            <div className="feature-spotlight__visual">
              <div className="feature-preview-card">
                <span>Conclusions of Law</span>
                <strong>Best passage surfaced</strong>
                <p>Results stay readable while preserving the same search logic and filters you already rely on.</p>
              </div>
            </div>
          </article>

          {!privateWorkspace && <WorkspaceCards />}
        </div>

        <aside className="dashboard-side-column">
          <section className="workspace-card">
            <div>
              <div className="eyebrow-with-icon">
                <ListChecks />
                <p className="page-eyebrow page-eyebrow--light">Operational Views</p>
              </div>
              <h3>Review surfaces</h3>
              <p>Jump into the real admin and review tools that are currently wired in this workspace.</p>
            </div>
            <div className="workflow-list">
              {operationalLinks.map((item) => (
                <Link key={item.href} href={item.href} className="workflow-row">
                  <div className="workflow-row__meta">
                    <span className="workflow-row__icon" aria-hidden="true">
                      <item.icon />
                    </span>
                    <span>
                      <strong>{item.title}</strong>
                      <small>{item.summary}</small>
                    </span>
                  </div>
                  <ArrowRight aria-hidden="true" />
                </Link>
              ))}
            </div>
            <div className="workspace-card__footer">
              Dashboard totals come from live API data where available; unfinished workflows are labeled as planned.
            </div>
          </section>
        </aside>
      </section>
      )}
    </main>
  );
}
