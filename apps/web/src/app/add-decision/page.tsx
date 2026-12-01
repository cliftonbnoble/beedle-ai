import AddDecisionPlaceholder from "@/components/add-decision-placeholder";
import { privateUploadPortal } from "@/lib/deployment";

export default function AddDecisionPage() {
  if (!privateUploadPortal) return <AddDecisionPlaceholder />;

  return (
    <main className="page-shell page-add-decision">
      <section className="page-hero">
        <div>
          <h2 className="page-title">Upload decisions</h2>
          <p className="page-copy">Send up to ten Word or Markdown files to the private review queue.</p>
        </div>
      </section>
      <section className="section-card" aria-labelledby="upload-portal-heading">
        <h3 id="upload-portal-heading">Operator upload portal</h3>
        <p>Sign in with your Cloudflare Access account. The portal saves each original and its extracted draft for review.</p>
        <p>Search includes a new decision after its review and a separate publication approval.</p>
        <a href={privateUploadPortal} className="inline-link">Open private uploads</a>
      </section>
    </main>
  );
}
