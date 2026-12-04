import { Component, lazy, Suspense, useCallback, useEffect, useRef, useState, type ReactNode } from "react";
import { Boxes, Sparkles } from "lucide-react";
import { MotionConfig, useReducedMotion } from "motion/react";
import { AnimatedBeam } from "@/components/ui/animated-beam";
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs";
import { phases, type FlowPhase } from "@/lib/data-flow";
import connectPoster from "@/assets/tower-connect.webp";

const TowerScene = lazy(() => import("@/components/tower-scene"));

class SceneBoundary extends Component<{ fallback: ReactNode; children: ReactNode }, { failed: boolean }> {
  state = { failed: false };

  static getDerivedStateFromError() {
    return { failed: true };
  }

  render() {
    return this.state.failed ? this.props.fallback : this.props.children;
  }
}

function TowerFallback({ phase, reducedMotion }: { phase: FlowPhase; reducedMotion: boolean }) {
  const diagram = useRef<HTMLDivElement>(null);
  const source = useRef<HTMLDivElement>(null);
  const tower = useRef<HTMLDivElement>(null);
  const agent = useRef<HTMLDivElement>(null);

  return (
    <div className="tower-fallback" ref={diagram} data-phase={phase}>
      <div className="fallback-node" ref={source}><Boxes size={22} /></div>
      <div className="fallback-tower" ref={tower}><i /><i /><i /><i /></div>
      <div className="fallback-node" ref={agent}><Sparkles size={22} /></div>
      {!reducedMotion && (
        <MotionConfig reducedMotion="user">
          <AnimatedBeam
            className={phase === "connect" ? "fallback-beam" : "fallback-beam beam-waiting"}
            containerRef={diagram} fromRef={source} toRef={tower}
            delay={0} duration={1} repeat={0} pathColor="#8876b0" pathOpacity={0.75}
            gradientStartColor="#a88bff" gradientStopColor="#ceffac"
            key={"source-" + phase}
          />
          <AnimatedBeam
            className={phase === "reuse" || phase === "structure" ? "fallback-beam" : "fallback-beam beam-waiting"}
            containerRef={diagram} fromRef={tower} toRef={agent} reverse={phase === "structure"}
            delay={0} duration={1} repeat={0} pathColor="#8876b0" pathOpacity={0.75}
            gradientStartColor="#a88bff" gradientStopColor="#ceffac"
            key={"agent-" + phase}
          />
        </MotionConfig>
      )}
    </div>
  );
}

export function DataFlow() {
  const [phase, setPhase] = useState<FlowPhase>("connect");
  const [showScene, setShowScene] = useState(false);
  const [sceneReady, setSceneReady] = useState(false);
  const [posterFailed, setPosterFailed] = useState(false);
  const stage = useRef<HTMLDivElement>(null);
  const reducedMotion = useReducedMotion() ?? false;
  const fallback = <TowerFallback phase={phase} reducedMotion={reducedMotion} />;
  const onFirstFrame = useCallback(() => setSceneReady(true), []);

  useEffect(() => {
    if (!stage.current) return;
    if (typeof IntersectionObserver === "undefined") {
      setShowScene(true);
      return;
    }

    const observer = new IntersectionObserver(([entry]) => {
      if (entry?.isIntersecting) {
        setShowScene(true);
        observer.disconnect();
      }
    }, { rootMargin: "160px" });
    observer.observe(stage.current);
    return () => observer.disconnect();
  }, []);

  return (
    <section className="demo" id="demo" aria-labelledby="data-flow-title" tabIndex={-1}>
      <h2 className="demo-label" id="data-flow-title">How data moves through Super Planet</h2>
      <Tabs value={phase} onValueChange={(value) => setPhase(value as FlowPhase)}>
        <div className="tower-stage" aria-hidden="true">
          <div className="tower-visual" ref={stage}>
            <SceneBoundary fallback={fallback}>
              {showScene && (
                <div className="tower-render" data-ready={sceneReady}>
                  <Suspense fallback={null}>
                    <TowerScene phase={phase} reducedMotion={reducedMotion} fallback={fallback} onFirstFrame={onFirstFrame} />
                  </Suspense>
                </div>
              )}
              {!sceneReady && (phase === "connect" && !posterFailed ? (
                <img className="tower-poster" src={connectPoster} alt="" fetchPriority="high" onError={() => setPosterFailed(true)} />
              ) : fallback)}
            </SceneBoundary>
          </div>
          <div className="tower-labels"><span>Data sources</span><span>Super Planet</span><span>AI agents</span></div>
        </div>
        <TabsList aria-label="Data flow stages" className="demo-tabs">
          {phases.map(({ id, label }) => <TabsTrigger key={id} value={id}>{label}</TabsTrigger>)}
        </TabsList>
        {phases.map(({ id, title, description }) => (
          <TabsContent className="phase-content" key={id} value={id}>
            <h3>{title}</h3>
            <p>{description}</p>
          </TabsContent>
        ))}
      </Tabs>
    </section>
  );
}
