"use client";

import Link from "next/link";
import { usePathname } from "next/navigation";
import { BookOpen, Database, GitBranch, Network } from "lucide-react";
import { useEffect, useState } from "react";
import { fetchHealth, getWorkspaceId } from "@/lib/api";
import { humanizeLabel } from "@/lib/format";

const NAV_ITEMS = [
  { href: "/", label: "DAG Studio", icon: Network },
  { href: "/checkpoints", label: "Checkpoints", icon: GitBranch },
  { href: "/policies", label: "Policies & Ledger", icon: BookOpen },
];

export function AppHeader() {
  const pathname = usePathname();
  const [backendLabel, setBackendLabel] = useState<string>("Connecting");
  const [isHealthy, setIsHealthy] = useState<boolean>(false);
  const [workspaceId, setWorkspaceId] = useState<string>("");

  useEffect(() => {
    setWorkspaceId(getWorkspaceId());
    let active = true;
    fetchHealth()
      .then((h) => {
        if (!active) return;
        setBackendLabel(humanizeLabel(h.storage_backend));
        setIsHealthy(h.status === "ok");
      })
      .catch(() => {
        if (!active) return;
        setBackendLabel("API Offline");
        setIsHealthy(false);
      });
    return () => {
      active = false;
    };
  }, []);

  return (
    <header className="no-print sticky top-0 z-40 border-b border-[#273549] bg-[#0b1120]/95 backdrop-blur-sm">
      <div className="mx-auto flex max-w-[1440px] flex-wrap items-center justify-between gap-3 px-4 py-3 sm:px-6">
        <div className="flex min-w-0 items-center gap-4">
          <Link
            href="/"
            className="nowrap-control flex items-center gap-2.5 text-[#f8fafc] transition-colors hover:text-[#06b6d4]"
          >
            <svg
              width="24"
              height="24"
              viewBox="0 0 24 24"
              fill="none"
              aria-hidden="true"
              className="shrink-0"
            >
              <rect
                x="1"
                y="1"
                width="22"
                height="22"
                rx="6"
                fill="#111827"
                stroke="#273549"
              />
              <circle cx="7" cy="12" r="2.2" fill="#06b6d4" />
              <circle cx="16.5" cy="7.5" r="2.2" fill="#10b981" />
              <circle cx="16.5" cy="16.5" r="2.2" fill="#f59e0b" />
              <path
                d="M9.1 11L14.4 8.4M9.1 13L14.4 15.6"
                stroke="#94a3b8"
                strokeWidth="1.4"
                strokeLinecap="round"
              />
            </svg>
            <span className="font-display text-lg font-semibold tracking-tight">
              graphops
            </span>
          </Link>

          <nav
            aria-label="Primary navigation"
            className="flex items-center gap-1 overflow-x-auto"
          >
            {NAV_ITEMS.map((item) => {
              const Icon = item.icon;
              const active =
                item.href === "/"
                  ? pathname === "/"
                  : pathname.startsWith(item.href);
              return (
                <Link
                  key={item.href}
                  href={item.href}
                  className={`nowrap-control inline-flex items-center gap-1.5 rounded-md border px-2.5 py-1.5 text-sm font-medium transition-colors ${
                    active
                      ? "border-[#06b6d4]/50 bg-[#06b6d4]/10 text-[#f8fafc]"
                      : "border-transparent text-[#94a3b8] hover:border-[#273549] hover:bg-[#111827] hover:text-[#f8fafc]"
                  }`}
                >
                  <Icon className="h-4 w-4 shrink-0" aria-hidden="true" />
                  <span>{item.label}</span>
                </Link>
              );
            })}
          </nav>
        </div>

        <div className="flex items-center gap-2">
          {workspaceId && (
            <span
              title="Isolated browser workspace identifier sent via X-Workspace-Id"
              className="nowrap-control hidden items-center rounded-md border border-[#273549] bg-[#111827] px-2 py-1 font-mono-tech text-[11px] text-[#94a3b8] md:inline-flex"
            >
              {workspaceId}
            </span>
          )}
          <span
            className={`nowrap-control inline-flex items-center gap-1.5 rounded-md border px-2.5 py-1 text-xs font-medium font-mono-tech ${
              isHealthy
                ? "border-[#10b981]/40 bg-[#10b981]/10 text-[#6ee7b7]"
                : "border-[#f59e0b]/40 bg-[#f59e0b]/10 text-[#fcd34d]"
            }`}
          >
            <Database className="h-3.5 w-3.5 shrink-0" aria-hidden="true" />
            <span>{backendLabel}</span>
          </span>
        </div>
      </div>
    </header>
  );
}
