import { useEffect, useState } from "react";
import { ArrowDown, ArrowRight } from "lucide-react";
import { Button } from "@/components/ui/button";
import { DataFlow } from "@/components/data-flow";
import { Connections, QuickStart, SiteHeader, UseCases, repo } from "@/components/landing-sections";
import type { Category } from "@/lib/use-cases";

export function App() {
  const [category, setCategory] = useState<Category>("all");
  const [selected, setSelected] = useState<Category | null>("query");
  useEffect(() => {
    const target = document.getElementById(window.location.hash.slice(1));
    target?.scrollIntoView();
  }, []);
  const chooseCategory = (id: Category) => {
    setCategory(id);
    setSelected(id === "all" ? "query" : id);
  };

  return (
    <>
      <a className="skip" href="#main">Skip to content</a>
      <SiteHeader onCase={chooseCategory} />
      <main id="main" tabIndex={-1}>
        <section className="wrap hero" aria-labelledby="hero-title">
          <div className="hero-copy">
            <h1 id="hero-title">Track your data on <em>your own server.</em></h1>
            <p>Connect AI agents over MCP. Collect data from apps and devices over HTTP. Use those records to track plans and goals.</p>
            <div className="hero-actions">
              <Button asChild className="primary"><a href="#quick-start">Open the Quick Start <ArrowRight aria-hidden="true" /></a></Button>
              <Button asChild variant="outline" className="secondary"><a href="#demo">Explore the data flow <ArrowDown aria-hidden="true" /></a></Button>
            </div>
            <p className="open-source">Open source · Self-hosted</p>
          </div>
          <DataFlow />
        </section>
        <UseCases category={category} selected={selected} onCategory={chooseCategory} onSelect={setSelected} />
        <Connections />
        <QuickStart />
      </main>
      <footer className="site-footer"><div className="wrap footer-inner"><a href="https://github.com/VitaCrew">Built by VitaCrew</a><a href={repo + "/blob/main/LICENSE"}>GPLv3</a></div></footer>
    </>
  );
}
