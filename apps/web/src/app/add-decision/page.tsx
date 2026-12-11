import { ArrowRight, FileCheck2, FileText, LockKeyhole, ShieldCheck } from "lucide-react";
import AddDecisionPlaceholder from "@/components/add-decision-placeholder";
import { privateUploadPortal } from "@/lib/deployment";

export default function AddDecisionPage() {
  if (!privateUploadPortal) return <AddDecisionPlaceholder />;

  return (
    <main className="page-shell page-add-decision">
      <section className="page-hero">
        <div>
          <p className="page-eyebrow">Document Intake</p>
          <h1 className="page-title">Uploads</h1>
          <p className="page-copy">
            Stage new court decisions for private extraction, side-by-side verification, and controlled corpus publication.
          </p>
        </div>
      </section>

      <section className="section-card upload-portal-card" aria-labelledby="upload-queue-heading">
        <div className="upload-portal-card__header">
          <div className="upload-portal-card__icon" aria-hidden="true">
            <LockKeyhole size={22} />
          </div>
          <div className="upload-portal-card__intro">
            <span className="upload-portal-card__badge">Operator Access Required</span>
            <h3 id="upload-queue-heading" className="upload-portal-card__title">Private upload queue</h3>
            <p className="upload-portal-card__lead">
              Upload up to 10 Word (.docx) or Markdown files at a time. Each file can be up to 512 KiB.
            </p>
          </div>
        </div>

        <div className="upload-portal-card__highlights">
          <div className="upload-portal-spec">
            <span className="upload-portal-spec__icon" aria-hidden="true"><FileText size={16} /></span>
            <div>
              <strong>Supported formats</strong>
              <span>Word (.docx) and Markdown (.md) files, up to 512 KiB each</span>
            </div>
          </div>
          <div className="upload-portal-spec">
            <span className="upload-portal-spec__icon" aria-hidden="true"><FileCheck2 size={16} /></span>
            <div>
              <strong>Side-by-side review</strong>
              <span>Approved operators can review each draft alongside its original</span>
            </div>
          </div>
          <div className="upload-portal-spec">
            <span className="upload-portal-spec__icon" aria-hidden="true"><ShieldCheck size={16} /></span>
            <div>
              <strong>Controlled release</strong>
              <span>Drafts stay private — publishing requires a separate approval</span>
            </div>
          </div>
        </div>

        <div className="upload-portal-card__footer">
          <p className="upload-portal-card__note">
            Approved operators can review each draft alongside its original. Publishing requires a separate approval.
          </p>
          <a href={privateUploadPortal} className="button-primary upload-portal-card__cta">
            Open upload queue <ArrowRight size={17} aria-hidden="true" />
          </a>
        </div>
      </section>
    </main>
  );
}
