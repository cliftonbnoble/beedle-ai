import type { Metadata } from "next";
import "./globals.css";
import { WorkspaceBoundary } from "@/components/workspace-boundary";
import AppShell from "@/components/app-shell";

export const metadata: Metadata = {
  title: "Beedle AI",
  description: "Search grounded municipal decision and law sources",
  icons: { icon: "/favicon.ico" }
};

export default function RootLayout({ children }: { children: React.ReactNode }) {
  return (
    <html lang="en">
      <body>
        <WorkspaceBoundary><AppShell>{children}</AppShell></WorkspaceBoundary>
      </body>
    </html>
  );
}
