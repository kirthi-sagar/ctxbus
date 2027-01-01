import "@fontsource-variable/inter";
import "./globals.css";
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
              <FaGithub aria-hidden size={19} /> GitHub
            </a>
          </div>
        </header>
        <main className="wrap">{children}</main>
        <footer>
          <div className="wrap bar">
            <Logo />
            <span>
              Free and open source forever.{" "}
              <a href={repo + "/blob/main/LICENSE"}>Apache-2.0</a>
            </span>
            <div className="flex gap-6">
              <a href="/privacy">Privacy</a>
              <a href="/terms">Terms</a>
              <a href={repo}>GitHub</a>
            </div>
          </div>
        </footer>
      </body>
    </html>
  );
}
