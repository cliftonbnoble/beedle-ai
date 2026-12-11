import Link from "next/link";
import { ArrowRight, Clock3 } from "lucide-react";
import { StatusPill } from "./status-pill";

export default function AddDecisionPlaceholder() {
  return (
    <main className="page-shell page-add-decision">
      <section className="page-hero">
        <div>
          <p className="page-eyebrow">Manual Intake</p>
          <h1 className="page-title">Add Decision</h1>
          <p className="page-copy">Browser uploads are planned and are not available yet.</p>
        </div>
        <StatusPill label="Decision upload" stateLabel="PLANNED" />
      </section>

      <section className="section-card upload-portal-card" aria-labelledby="intake-planned-title">
        <div className="upload-portal-card__header">
          <div className="upload-portal-card__icon upload-portal-card__icon--muted" aria-hidden="true">
            <Clock3 size={22} />
          </div>
          <div className="upload-portal-card__intro">
            <h3 id="intake-planned-title" className="upload-portal-card__title">Browser intake is not available</h3>
            <p className="upload-portal-card__lead">
              This page cannot select, receive or upload files. No document is being scanned, processed or added to search here.
            </p>
          </div>
        </div>

        <div className="upload-portal-card__body">
          <p>
            For new documents, contact your corpus operator to use the documented ingestion workflow. That workflow requires source validation and review before publication.
          </p>
          <p>
            Operators can <Link href="/admin/ingestion" className="inline-link inline-link--compact">review documents already ingested <ArrowRight size={15} aria-hidden="true" /></Link> in the reviewer queue.
          </p>
        </div>
      </section>
    </main>
  );
}
