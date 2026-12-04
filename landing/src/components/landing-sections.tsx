import { Fragment, useEffect, useRef, useState, type CSSProperties } from "react";
import { AppWindow, ArrowRight, ArrowUpRight, Cable, Check, ChevronDown, ChevronLeft, ChevronRight, Copy, FileText, LockKeyhole, Menu, Plus, Search, Sparkle, Target, TerminalSquare } from "lucide-react";
import { Button } from "@/components/ui/button";
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs";
import { categories, examples, type Category } from "@/lib/use-cases";

export const repo = "https://github.com/VitaCrew/Super-Planet";
export const docs = import.meta.env.BASE_URL + "docs/";
const source = repo + "/blob/main/";
const mcp = source + "docs/generic-event-ingestion.md#connect-an-ai-agent";
const access = source + "docs/data-and-permissions.md";
const logo = docs + "assets/super-planet-logo.png";
const marks = { record: Plus, query: Search, plan: Target, access: LockKeyhole };
const caseLabel = (id: Category) => categories.find(([value]) => value === id)?.[1];
const menuGroups = [
  { name: "Features", title: "Explore the platform", summary: "See how Super Planet connects and stores your data.", action: "Explore the data flow", href: "#demo", items: [
    { title: "Data flow", icon: Sparkle, text: "Connect, structure, store, and reuse data.", href: "#demo" },
    { title: "Connections & permissions", icon: LockKeyhole, text: "See how sources and agents access your server.", href: "#how-it-works" },
    { title: "Data types", icon: AppWindow, text: "Register records, events, and time series.", href: source + "docs/generic-event-ingestion.md#register-a-type" },
  ] },
  { name: "Use cases", title: "Explore use cases", summary: "See how people can record, query, and use data with their AI.", action: "View all examples", href: "#use-cases", items: examples.map(({id, summary}) =>
    ({title: caseLabel(id), icon: marks[id], text: summary, href: "#use-cases", example: id})) },
  { name: "Resources", title: "Set up Super Planet", summary: "Install the server and connect your tools.", action: "Open the Quick Start", href: "#quick-start", items: [
    { title: "Quick Start", icon: TerminalSquare, text: "Run the server and verify the gateway.", href: "#quick-start" },
    { title: "MCP connection guide", icon: Cable, text: "Authorize and connect an AI client.", href: mcp },
    { title: "Architecture docs", icon: FileText, text: "Explore the system and its interfaces.", href: docs },
    { title: "GitHub", icon: ArrowUpRight, text: "Browse the source and report issues.", href: repo },
  ] },
] as const;

export function SiteHeader({ onCase }: { onCase: (id: Category) => void }) {
  const [open, setOpen] = useState("");
  const [mobile, setMobile] = useState(false);
  const [anchor, setAnchor] = useState(() => window.location.hash);
  const root = useRef<HTMLElement>(null);
  const menuButton = useRef<HTMLButtonElement>(null);
  const activeButton = useRef<HTMLButtonElement | null>(null);
  useEffect(() => {
    const outside = (event: PointerEvent) => {
      if (event.target instanceof Node && !root.current?.contains(event.target)) {
        setOpen("");
        setMobile(false);
      }
    };
    const onHashChange = () => setAnchor(window.location.hash);
    document.addEventListener("pointerdown", outside);
    window.addEventListener("hashchange", onHashChange);
    return () => {
      document.removeEventListener("pointerdown", outside);
      window.removeEventListener("hashchange", onHashChange);
    };
  }, []);
  const close = () => { setOpen(""); setMobile(false); };
  const chooseCase = (id: Category) => { onCase(id); close(); };

  return (
    <header ref={root} className="site-header upgraded-header" onKeyDown={(event) => {
      if (event.key !== "Escape" || (!open && !mobile)) return;
      event.preventDefault();
      if (open) { setOpen(""); activeButton.current?.focus(); }
      else { setMobile(false); menuButton.current?.focus(); }
    }}>
      <div className="wrap header-inner">
        <a className="brand" href={import.meta.env.BASE_URL}><img src={logo} width="38" height="38" alt="" />Super Planet</a>
        <Button ref={menuButton} className="mobile-nav-trigger" variant="outline" size="icon" aria-label={mobile ? "Close menu" : "Open menu"} aria-expanded={mobile} aria-controls="site-nav" onClick={() => {
          setMobile(!mobile);
          setOpen("");
        }}><Menu aria-hidden="true" /></Button>
        <nav id="site-nav" aria-label="Main navigation" className={mobile ? "site-nav mobile-open" : "site-nav"}>
          {menuGroups.map(({name, title, summary, action, href, items}) => (
            <div className="nav-group" key={name}>
              <button type="button" className="nav-trigger" data-current={!open && (anchor === href || (name === "Features" && anchor === "#how-it-works"))} aria-expanded={open === name} onClick={(event) => {
                activeButton.current = event.currentTarget;
                setOpen(open === name ? "" : name);
              }}>{name}<ChevronDown size={16} /></button>
              {open === name && <div className="nav-popover">
                <a className="nav-highlight" href={href} onClick={name === "Use cases" ? () => chooseCase("all") : close}>
                  <strong>{title}</strong><span>{summary}</span><span className="nav-highlight-action">{action}<ArrowRight size={16} /></span>
                </a>
                <div className="nav-links">
                  {items.map(item => <a href={item.href} key={item.title} onClick={"example" in item ? () => chooseCase(item.example) : close}>
                    <span className="menu-icon"><item.icon size={17} aria-hidden="true" /></span>
                    <span><strong>{item.title}</strong><small>{item.text}</small></span>
                  </a>)}
                </div>
              </div>}
            </div>
          ))}
          <Button asChild className="primary mobile-self-host"><a href="#quick-start" onClick={close}>Self-host <ArrowUpRight /></a></Button>
        </nav>
        <Button asChild className="primary desktop-self-host"><a href="#quick-start">Self-host <ArrowUpRight /></a></Button>
      </div>
    </header>
  );
}

function CopyButton({ text, label }: { text: string; label: string }) {
  const [result, setResult] = useState("");
  useEffect(() => { setResult(""); }, [text]);
  return <span className="copy-control">
    <Button type="button" size="sm" className="copy-button" onClick={async () => {
      try {
        await navigator.clipboard.writeText(text);
        setResult("Copied");
      } catch {
        setResult("Select the text to copy it manually.");
      }
    }}>{result === "Copied" ? <Check /> : <Copy />}{label}</Button>
    <span role="status">{result}</span>
  </span>;
}

export function UseCases({ category, selected, onCategory, onSelect }: {
  category: Category;
  selected: Category | null;
  onCategory: (value: Category) => void;
  onSelect: (value: Category | null) => void;
}) {
  const filtered = category === "all" ? examples : examples.filter((item) => item.id === category);

  return <section className="landing-section" id="use-cases" aria-labelledby="cases-title"><div className="wrap">
    <h2 id="cases-title">Explore what you can do.</h2>
    <p className="section-lead">See what your AI can save, retrieve, and update in Super Planet.</p>
    <div className="case-filters" role="group" aria-label="Filter use cases">
      {categories.map(([id,label]) => <button key={id} type="button" aria-pressed={category === id} onClick={() => onCategory(id)}>{label}</button>)}
    </div>
    <div className="case-grid" style={{"--case-count": filtered.length} as CSSProperties}>
      {filtered.map((example) => {
        const Icon = marks[example.id];
        const expanded = selected === example.id;
        return <Fragment key={example.id}>
          <article className="case-row" data-selected={expanded}>
            <span className="feature-icon"><Icon size={21} aria-hidden="true" /></span>
            <div><small>{caseLabel(example.id)}</small><h3>{example.title}</h3><p>{example.summary}</p></div>
            <Button size="sm" variant={expanded ? "default" : "outline"} aria-expanded={expanded} aria-controls={"example-" + example.id} aria-label={(expanded ? "Viewing, hide example: " : "See example: ") + example.title} onClick={() => onSelect(expanded ? null : example.id)}>{expanded ? "Viewing" : "See example"}<ArrowRight /></Button>
          </article>
          <section className="sample-panel" hidden={!expanded} id={"example-" + example.id} aria-label={example.title + " preview"}>
            <div className="dark-panel-head"><strong>{"preview" in example ? example.preview : example.title}</strong><span>Sample data</span></div>
            <div className="sample-body">
              <div className="sample-prompt"><strong>Ask your AI</strong><p>{example.prompt}</p></div>
              <div className="sample-result">
                <div className="result-heading">
                  <div><h3>{example.result}</h3>{"detail" in example && <p>{example.detail}</p>}</div>
                  {"highlight" in example && <span>{example.highlight}</span>}
                </div>
                <table aria-label={example.result}><thead><tr>{example.columns.map(column => <th key={column} scope="col">{column}</th>)}</tr></thead>
                <tbody>{example.rows.map(row => <tr key={row[0]}>{row.map((cell, index) => <td key={example.columns[index]}>{cell}</td>)}</tr>)}</tbody></table>
                <p>{example.note}</p>
              </div>
              <div className="sample-actions"><CopyButton text={example.prompt} label="Copy prompt" /><a href={source + example.guide}>Connection guide <ArrowUpRight size={15} /></a></div>
            </div>
          </section>
        </Fragment>;
      })}
    </div>
  </div></section>;
}

const quickSteps = [
  ["Start the server", "Set credentials and run Docker Compose."],
  ["Check the gateway", "Confirm the local health endpoint responds."],
  ["Connect an AI agent", "Set up identity, consent, and MCP access."],
] as const;

function CodeBlock({ title, text }: { title: string; text: string }) {
  return <div className="command-group">
    <div><strong>{title}</strong><CopyButton label="Copy" text={text} /></div>
    <pre><code>{text.split("\n").map(line => <span className="command-line" key={line}>{line}</span>)}</code></pre>
  </div>;
}

export function QuickStart() {
  const [step, setStep] = useState("0");
  const gatewayTab = useRef<HTMLButtonElement>(null);
  return <section className="quick-section" id="quick-start" aria-labelledby="quick-title"><div className="wrap landing-section">
    <h2 id="quick-title">Run Super Planet<br />on your server.</h2>
    <p className="section-lead">Start the stack, verify the gateway, and connect an AI agent.</p>
    <Tabs value={step} onValueChange={setStep} orientation="vertical" className="setup-grid">
      <TabsList className="setup-list" aria-label="Quick Start steps">
        {quickSteps.map(([title,desc], i) => <TabsTrigger ref={i === 1 ? gatewayTab : undefined} key={title} className="setup-step" value={String(i)}>
          <span className="step-number" aria-hidden="true">{i+1}</span><span><strong>{title}</strong><small>{desc}</small></span>
          {step === String(i) && <ArrowRight className="active-step-arrow" aria-hidden="true" />}
        </TabsTrigger>)}
      </TabsList>
      <TabsContent value="0" className="setup-panel">
        <div className="dark-panel-head"><strong><TerminalSquare size={19} />Start the server</strong><span>Docker Compose</span></div>
        <div className="setup-body">
          <CodeBlock title="Get the project" text={"git clone https://github.com/VitaCrew/Super-Planet.git\ncd Super-Planet\ncp .env.example .env"} />
          <p>Set a database password and distinct service tokens in <code>.env</code> before starting.</p>
          <CodeBlock title="Start the stack" text="docker compose up --build --wait" />
        </div>
        <div className="setup-footer">
          <span>Docker with Compose required</span>
          <button type="button" onClick={() => {
            setStep("1");
            gatewayTab.current?.focus();
          }}>Next: Check the gateway <ArrowRight size={16} /></button>
        </div>
      </TabsContent>
      <TabsContent value="1" className="setup-panel">
        <div className="dark-panel-head"><strong><TerminalSquare size={19} />Check the gateway</strong></div>
        <div className="setup-body"><CodeBlock title="Check the local HTTP endpoint" text="curl --fail http://127.0.0.1:17842/healthz" /><p>A successful response confirms the gateway is reachable.</p></div>
      </TabsContent>
      <TabsContent value="2" className="setup-panel">
        <div className="dark-panel-head"><strong><TerminalSquare size={19} />Connect an AI agent</strong><span>MCP</span></div>
        <div className="setup-body"><p>Configure the user identity, domain access, and client consent. Then connect your MCP client and use the walkthrough to write and read back your first record.</p><a href={source + "docs/first-record.md"}>First-record walkthrough <ArrowUpRight size={16} /></a></div>
      </TabsContent>
    </Tabs>
    <a className="text-link" href={repo + "#installation"}>Full installation guide <ArrowUpRight size={16} /></a>
  </div></section>;
}

const permissions = [
  ["Read records","Read consent is active.","Allowed"],
  ["Write records","Writes require separate consent.","Consent required"],
  ["Revoke access","Withdraw this client’s consent.","Blocks new requests"],
] as const;

export function Connections() {
  return <section id="how-it-works" className="landing-section" aria-labelledby="connect-title"><div className="wrap">
    <h2 id="connect-title">Connect your tools.<br />Control who can read and write.</h2>
    <p className="section-lead">AI agents and data sources connect to a Super Planet server you control.</p>
    <div className="connection-cards">
      <div className="connection-map">
        <h3>Two ways to connect</h3>
        <div className="route-map">
          <div className="route-source"><Sparkle size={20} aria-hidden="true" /><div><strong>AI agents</strong><small>Read and write data</small></div></div>
          <div className="route-path" role="img" aria-label="MCP, bidirectional"><span>MCP</span><div aria-hidden="true"><ChevronLeft /><ChevronRight /></div></div>
          <div className="route-target"><img src={logo} width="62" height="62" alt="" /><strong>Super Planet</strong><small>Your server</small></div>
          <div className="route-source"><AppWindow size={20} aria-hidden="true" /><div><strong>Apps &amp; devices</strong><small>Send events and time series</small></div></div>
          <div className="route-path" role="img" aria-label="HTTP ingest, to Super Planet"><span>HTTP ingest</span><div aria-hidden="true"><ChevronRight /></div></div>
        </div>
        <ul className="data-types"><li>Records</li><li>Events</li><li>Time series</li></ul>
      </div>
      <div className="permission-card">
        <div className="permission-head"><div><h3>Agent permissions</h3><p>One connected agent · Activity domain</p></div><span>Example</span></div>
        {permissions.map(([title,detail,status], index) => <div className="permission-row" key={title}>
          <div><strong>{title}</strong><p>{detail}</p></div><span className={"permission-status permission-" + index}>{index === 0 && <Check size={13} aria-hidden="true" />}{status}</span>
        </div>)}
        <a href={access}>View the access model <ArrowUpRight size={16} /></a>
      </div>
    </div>
  </div></section>;
}
