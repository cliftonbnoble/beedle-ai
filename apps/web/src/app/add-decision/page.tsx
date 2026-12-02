import { ArrowRight, LockKeyhole } from "lucide-react";
import AddDecisionPlaceholder from "@/components/add-decision-placeholder";
import { privateUploadPortal } from "@/lib/deployment";

export default function AddDecisionPage() {
  if (!privateUploadPortal) return <AddDecisionPlaceholder />;

  return (
    <main className="page-shell page-add-decision">
      <section className="page-hero">
        <h2 className="page-title">Uploads</h2>
      </section>
      <section className="section-card" aria-labelledby="upload-queue-heading">
        <LockKeyhole size={20} aria-hidden="true" />
        <h3 id="upload-queue-heading">Private upload queue</h3>
        <p>Upload up to 10 Word (.docx) or Markdown files at a time. Each file can be up to 512 KiB.</p>
        <p>Approved operators can review each draft alongside its original. Publishing requires a separate approval.</p>
        <a href={privateUploadPortal} className="inline-link">Open upload queue <ArrowRight aria-hidden="true" /></a>
      </section>
    </main>
  );
}
