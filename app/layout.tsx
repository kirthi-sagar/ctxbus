import "@fontsource-variable/inter";
import "./globals.css";
import { Layers, ArrowUpRight } from "lucide-react";
import { FaGithub } from "react-icons/fa";
import { Navigation } from "./controls";
export const metadata = {
  title: {
    default: "ctxbus — Shared context for coding assistants",
    template: "%s · ctxbus",
  },
  description:
    "A free, open-source local-first context bus for coding assistants. Share messages, work and facts across tools.",
};
export const viewport = { themeColor: "#ffffff" };
const repo = "https://github.com/kirthi-sagar/ctxbus";
function Logo() {
  return (
    <a className="logo" href="/">
      <Layers size={34} strokeWidth={2.5} />
      ctxbus
    </a>
  );
}
export default function Layout({ children }: { children: React.ReactNode }) {
  return (
    <html lang="en" className="bg-background">
      <body className="font-sans">
        <header>
          <div className="wrap bar">
            <Logo />
            <Navigation />
            <a className="btn git" href={repo}>
              <FaGithub size={19} />
              GitHub <ArrowUpRight size={16} />
            </a>
          </div>
        </header>
        <main className="wrap">{children}</main>
        <footer>
          <div className="wrap bar">
            <Logo />
            <span>
              Free and open source forever ·{" "}
              <a href={repo + "/blob/main/LICENSE"}>Apache-2.0</a>
            </span>
            <a href={repo}>Source on GitHub ↗</a>
          </div>
        </footer>
      </body>
    </html>
  );
}
