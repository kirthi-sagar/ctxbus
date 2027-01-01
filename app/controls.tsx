"use client";
import { useState } from "react";
import { usePathname } from "next/navigation";
import {
  ArrowRight,
  Copy,
  Menu,
  X,
  ShieldCheck,
  SquareTerminal,
  Check,
} from "lucide-react";
import { FaWindows, FaApple, FaLinux } from "react-icons/fa";
export function Navigation() {
  const [open, set] = useState(false);
  const path = usePathname();
  return (
    <>
      <button
        className="menu"
        aria-expanded={open}
        aria-label="Navigation"
        onClick={() => set(!open)}
      >
        {open ? <X /> : <Menu />}
      </button>
      <nav className={open ? "shown" : ""}>
        {["Home", "Install", "Docs", "Security", "Releases"].map((label, i) => {
          const href = i ? "/" + label.toLowerCase() : "/";
          return (
            <a
              key={href}
              href={href}
              aria-current={path === href ? "page" : undefined}
            >
              {label}
            </a>
          );
        })}
      </nav>
    </>
  );
}
const commands = [
  `( set -e; f=$(mktemp); trap 'rm -f "$f"' EXIT; curl -fsSL https://raw.githubusercontent.com/kirthi-sagar/ctxbus/main/install.sh -o "$f"; sh "$f" )`,
  `$f = Join-Path ([IO.Path]::GetTempPath()) "$([guid]::NewGuid()).ps1"; try { Invoke-WebRequest -UseBasicParsing https://raw.githubusercontent.com/kirthi-sagar/ctxbus/main/install.ps1 -OutFile $f -ErrorAction Stop; powershell -NoProfile -ExecutionPolicy Bypass -File $f } finally { Remove-Item -LiteralPath $f -Force -ErrorAction SilentlyContinue }`,
];
export function Installer() {
  const [win, set] = useState(false);
  const [status, notify] = useState("Copy");
  const cmd = commands[Number(win)];
  async function copy() {
    try {
      await navigator.clipboard.writeText(cmd);
      notify("Copied");
    } catch {
      const range = document.createRange();
      range.selectNodeContents(document.querySelector("#command")!);
      window.getSelection()?.removeAllRanges();
      window.getSelection()?.addRange(range);
      notify("Selected");
    }
    setTimeout(() => notify("Copy"), 2400);
  }
  return (
    <section id="install">
      <div className="panel">
        <div className="row">
          <h2>
            <SquareTerminal />
            Install ctxbus
          </h2>
          <div className="flex">
            <button
              aria-pressed={!win}
              onClick={() => {
                set(false);
                notify("Copy");
              }}
            >
              <FaLinux />
              <FaApple /> Linux / macOS
            </button>
            <button
              aria-pressed={win}
              onClick={() => {
                set(true);
                notify("Copy");
              }}
            >
              <FaWindows /> Windows
            </button>
          </div>
        </div>
        <div className="shell">
          <b aria-hidden>{win ? "PS>" : "$"}</b>
          <code id="command" aria-label={win ? "PowerShell" : "Shell"}>
            {cmd}
          </code>
          <button className="btn" aria-live="polite" onClick={copy}>
            {status === "Copied" ? <Check /> : <Copy />}
            {status}
          </button>
        </div>
      </div>
      <div className="note">
        <span>
          <ShieldCheck size={17} /> Signed with Ed25519 · Requires OpenSSL 3+
        </span>
        <a href={usePathname() === "/install" ? "#verification" : "/install"}>
          Installation guide <ArrowRight size={16} />
        </a>
      </div>
    </section>
  );
}
