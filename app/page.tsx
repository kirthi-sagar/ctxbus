import {
  ArrowRight,
  BookOpen,
  MessagesSquare,
  ShieldCheck,
  GitFork,
  Box,
  FileCheck2,
  History,
} from "lucide-react";
import { Installer } from "./controls";
import { cms } from "../cms";
const icons = [MessagesSquare, ShieldCheck, GitFork, Box, FileCheck2, History];
export default async function Home() {
  const { data } = (await cms.getEntry("home", "overview"))!;
  return (
    <>
      <div className="hero">
        <div>
          <small>
            <span>Local-first</span>
            <span>Open source</span>
          </small>
          <h1>
            Shared context for
            <br />
            <em>
              coding assistants<span>.</span>
            </em>
          </h1>
          <p>{data.summary}</p>
          <div className="flex gap-3">
            <a className="btn primary" href="#install">
              Get started <ArrowRight />
            </a>
            <a className="btn" href="/docs">
              <BookOpen />
              Read docs
            </a>
          </div>
        </div>
      </div>
      <Installer />
      <section className="block">
        <small>Capabilities</small>
        <h2>What ctxbus does</h2>
        <div className="tiles">
          {data.features.map(({ title, text }, i) => {
            const Icon = icons[i] || Box;
            return (
              <article key={title}>
                <Icon />
                <h3>{title}</h3>
                <p>{text}</p>
              </article>
            );
          })}
        </div>
      </section>
      <section className="block">
        <small>Quickstart</small>
        <h2>Start a local workspace</h2>
        <div className="tiles">
          {["Install ctxbus", "Initialize and start", "Check your setup"].map(
            (title, i) => (
              <article key={title}>
                <small>0{i + 1}</small>
                <h3>{title}</h3>
                {
                  [
                    <a key="1" href="#install">
                      Copy your install command ↑
                    </a>,
                    <code key="2">
                      ctxbus init
                      <br />
                      ctxbus start --operator
                    </code>,
                    <p key="3">
                      In another terminal, run <code>ctxbus doctor</code>.
                    </p>,
                  ][i]
                }
              </article>
            ),
          )}
        </div>
      </section>
      <section className="block">
        <h2>Local Operator Console</h2>
        <p>
          Open the private localhost link printed at startup to inspect peers,
          work and conflicts. Keep the link private.
        </p>
        <a className="btn primary" href="/console/index.html">
          Explore console demo <ArrowRight />
        </a>
      </section>
    </>
  );
}
