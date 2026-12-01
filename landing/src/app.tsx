import { ArrowDown, ArrowUpRight, Database, Layers3, LockKeyhole } from "lucide-react";
import { Button } from "@/components/ui/button";
import { DataFlow } from "@/components/data-flow";

const repo = "https://github.com/VitaCrew/Super-Tower";
const installUrl = repo + "#quick-start";
const docsUrl = import.meta.env.BASE_URL + "docs/";
const logo = docsUrl + "assets/super-tower-logo.png";

export function App() {
  return (
    <>
      <a className="skip" href="#main">Skip to content</a>
      <header className="site-header">
        <div className="wrap header-inner">
          <a className="brand" href={import.meta.env.BASE_URL} aria-label="Super Tower home"><img src={logo} width="38" height="38" alt="" />Super Tower</a>
          <nav aria-label="Main navigation">
            <a href="#how-it-works">How it works</a>
            <a href={docsUrl}>Docs</a>
            <a className="github-link" href={repo}>GitHub <ArrowUpRight size={15} aria-hidden="true" /></a>
          </nav>
        </div>
      </header>
      <main id="main" tabIndex={-1}>
        <section className="wrap hero" aria-labelledby="hero-title">
          <div className="hero-copy">
            <h1 id="hero-title">Bring your data together <em>with AI.</em></h1>
            <p>Define the kinds of data you want to keep. Connect AI agents and other sources, organize their data, and store it on a server you control.</p>
            <div className="hero-actions">
              <Button asChild className="primary"><a href="#demo">Explore the data flow <ArrowDown aria-hidden="true" /></a></Button>
              <Button asChild variant="outline" className="secondary"><a href={installUrl}>Self-host <ArrowUpRight aria-hidden="true" /></a></Button>
            </div>
            <p className="open-source">Open source · Self-hosted</p>
          </div>
          <DataFlow />
        </section>
        <section className="connection-section" id="how-it-works" aria-labelledby="how-title">
          <div className="wrap connection-layout">
            <div className="section-intro">
              <h2 id="how-title">Your data, on your terms.</h2>
              <p>Use one platform for the data you already have and the data you’ll collect next.</p>
              <a className="text-link" href={docsUrl}>Explore the architecture <ArrowUpRight size={17} aria-hidden="true" /></a>
            </div>
            <dl className="connection-list">
              <div><dt><Layers3 aria-hidden="true" />Define what you want to store</dt><dd>Register your own record, event, and time-series types. Data from AI agents, apps, and devices can follow the same contracts.</dd></div>
              <div><dt><Database aria-hidden="true" />Read and write through MCP</dt><dd>Connected agents can work with records, plans, and goals. Imported records can retain their original source and identifiers.</dd></div>
              <div><dt><LockKeyhole aria-hidden="true" />Choose who can access what</dt><dd>Keep the data on a server you run. Grant and revoke read and write consent for each client and data domain.</dd></div>
            </dl>
          </div>
        </section>
        <section className="wrap start-section" aria-labelledby="start-title">
          <div><h2 id="start-title">Run Super Tower on your server.</h2><p>Start with Docker Compose, then connect your first AI agent or source.</p></div>
          <Button asChild className="primary"><a href={installUrl}>Open the Quick Start <ArrowUpRight aria-hidden="true" /></a></Button>
        </section>
      </main>
      <footer className="site-footer"><div className="wrap footer-inner"><a href="https://github.com/VitaCrew">Built by VitaCrew</a><a href={repo + "/blob/main/LICENSE"}>GPLv3</a></div></footer>
    </>
  );
}
