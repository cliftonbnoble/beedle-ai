import AssistantClient from "./assistant-client";

// Keep the route itself server-side and mount a single client boundary.
// All workspace data still waits for the session gate in the root layout.
export default function AssistantPage() {
  return <AssistantClient />;
}
