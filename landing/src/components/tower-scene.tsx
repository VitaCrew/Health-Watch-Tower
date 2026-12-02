import { useEffect, useLayoutEffect, useMemo, useRef, type ReactNode } from "react";
import { Line, RoundedBox } from "@react-three/drei";
import { Canvas, useFrame, useThree } from "@react-three/fiber";
import { CurvePath, LineCurve3, OrthographicCamera, Vector3, type Mesh, type Vector3Tuple } from "three";
import type { FlowPhase } from "@/lib/data-flow";

const sources: Vector3Tuple = [-2.65, -0.64, 0.58];
const agent: Vector3Tuple = [2.65, -0.64, 0.38];
const inbound: Vector3Tuple[] = [sources, [-1.95, -0.64, 0.58], [-1.53, -0.24, 0.58], [-1.09, -0.24, 0.58]];
const outbound: Vector3Tuple[] = [[1.23, -0.85, 0.7], [1.77, -0.85, 0.7], [2.02, -0.64, 0.38], agent];
const structure: Vector3Tuple[] = [agent, [2.13, -0.37, 0.38], [1.6, 0.47, 0.38], [0.93, 0.47, 0.38]];
const store: Vector3Tuple[] = [[0.55, 0.48, 0.83], [0.55, -0.01, 0.93], [0.55, -0.8, 1.05]];
const paths: Record<FlowPhase, Vector3Tuple[]> = {
  connect: inbound,
  structure,
  store,
  reuse: outbound,
};

const levels = [
  { y: -0.86, width: 2.65, depth: 1.82, accent: "#8060df", phase: "store" },
  { y: -0.18, width: 2.4, depth: 1.6, accent: "#a485f3", phase: "connect" },
  { y: 0.5, width: 2.15, depth: 1.39, accent: "#bc9dff", phase: "structure" },
] as const;

function FitCamera() {
  const { camera, size, invalidate } = useThree();

  useLayoutEffect(() => {
    if (!(camera instanceof OrthographicCamera)) return;

    camera.zoom = Math.min(size.width / 6.65, size.height / 3.65);
    camera.lookAt(0, -0.02, 0);
    camera.updateProjectionMatrix();
    invalidate();
  }, [camera, size.height, size.width, invalidate]);

  return null;
}

function ReportFirstFrame({ onFirstFrame }: { onFirstFrame: () => void }) {
  const afterFrame = useRef<number | null>(null);
  useFrame(() => {
    // React Three Fiber invokes useFrame before drawing the scene.
    afterFrame.current ??= requestAnimationFrame(onFirstFrame);
  });
  useEffect(() => () => {
    if (afterFrame.current !== null) cancelAnimationFrame(afterFrame.current);
  }, []);
  return null;
}

function Packet({ points }: { points: Vector3Tuple[] }) {
  const packet = useRef<Mesh>(null);
  const startedAt = useRef<number | null>(null);
  const track = useMemo(() => {
    const curve = new CurvePath<Vector3>();
    for (let index = 1; index < points.length; index += 1) {
      curve.add(new LineCurve3(new Vector3(...points[index - 1]), new Vector3(...points[index])));
    }
    return curve;
  }, [points]);

  useFrame(({ invalidate }) => {
    if (!packet.current) return;

    const now = performance.now();
    startedAt.current ??= now;
    const progress = Math.min((now - startedAt.current) / 1150, 1);
    track.getPoint(progress, packet.current.position);
    packet.current.visible = progress < 1;
    if (progress < 1) invalidate();
  });

  return (
    <mesh ref={packet} position={points[0]}>
      <octahedronGeometry args={[0.109, 0]} />
      <meshBasicMaterial color="#edffcf" />
    </mesh>
  );
}

function Tower({ phase }: { phase: FlowPhase }) {
  return (
    <>
      <RoundedBox args={[3.04, 0.16, 2.15]} position={[0, -1.21, 0]} radius={0.065} smoothness={3}>
        <meshStandardMaterial color="#332653" roughness={0.83} />
      </RoundedBox>
      {levels.map(({ y, width, depth, accent, phase: level }) => {
        const active = phase === level || (phase === "reuse" && level === "store");
        return (
          <group key={level} position={[0, y, 0]}>
            <RoundedBox args={[width, 0.36, depth]} radius={0.07} smoothness={3}>
              <meshStandardMaterial color={active ? "#6945ba" : "#503884"} roughness={0.48} metalness={0.17} />
            </RoundedBox>
            <RoundedBox args={[width - 0.14, 0.061, depth - 0.14]} position={[0, 0.19, 0]} radius={0.026} smoothness={3}>
              <meshStandardMaterial color={accent} roughness={0.52} />
            </RoundedBox>
            <mesh position={[-width * 0.16, 0, depth / 2 + 0.003]}>
              <boxGeometry args={[width * 0.48, 0.052, 0.01]} />
              <meshBasicMaterial color={active ? "#ceffac" : "#9c82cc"} />
            </mesh>
            {[0.23, 0.3, 0.37].map((offset) => (
              <mesh key={offset} position={[width * offset, 0, depth / 2 + 0.003]}>
                <boxGeometry args={[0.045, 0.045, 0.012]} />
                <meshBasicMaterial color={active ? "#ceffac" : "#9c82cc"} />
              </mesh>
            ))}
          </group>
        );
      })}
      <mesh position={[0, 1.02, 0]} scale={[1, 1.22, 1]}>
        <octahedronGeometry args={[0.238, 0]} />
        <meshStandardMaterial color="#c5ffa2" emissive="#4f8742" emissiveIntensity={0.72} roughness={0.45} />
      </mesh>
    </>
  );
}

function Endpoints() {
  return (
    <>
      <group position={[-2.65, -1.08, 0.58]}>
        <RoundedBox args={[0.82, 0.15, 0.82]} radius={0.05} smoothness={3}>
          <meshStandardMaterial color="#4a3968" />
        </RoundedBox>
        {[-0.2, 0, 0.2].map((x, index) => (
          <RoundedBox key={x} args={[0.13, 0.36 + index * 0.12, 0.39]} position={[x, 0.23 + index * 0.06, 0]} radius={0.031} smoothness={3}>
            <meshStandardMaterial color={index === 2 ? "#d2b9ff" : "#9e7de2"} roughness={0.5} />
          </RoundedBox>
        ))}
      </group>
      <group position={[2.65, -1.08, 0.38]}>
        <RoundedBox args={[0.82, 0.15, 0.82]} radius={0.05} smoothness={3}>
          <meshStandardMaterial color="#4a3968" />
        </RoundedBox>
        <mesh position={[0, 0.37, 0]}>
          <icosahedronGeometry args={[0.31, 0]} />
          <meshStandardMaterial color="#bea8ff" roughness={0.42} metalness={0.19} />
        </mesh>
      </group>
    </>
  );
}

type Props = { phase: FlowPhase; reducedMotion: boolean; fallback: ReactNode; onFirstFrame: () => void };

export default function TowerScene({ phase, reducedMotion, fallback, onFirstFrame }: Props) {
  return (
    <Canvas
      orthographic
      camera={{ position: [4.2, 3.45, 8.4], near: 0.1, far: 80 }}
      dpr={[1, 1.5]}
      frameloop="demand"
      gl={{ alpha: true, antialias: true }}
      fallback={fallback}
    >
      <FitCamera />
      <ReportFirstFrame onFirstFrame={onFirstFrame} />
      <ambientLight intensity={0.86} />
      <directionalLight position={[1, 4, 4]} intensity={2.05} color="#e1d6ff" />
      <directionalLight position={[-3, 2, -2]} intensity={1.0} color="#9f8adf" />
      <gridHelper args={[9, 27, "#4b3a69", "#392d52"]} position={[0, -1.31, 0]} />
      <Line points={inbound} color="#5f4e81" lineWidth={1.25} />
      <Line points={outbound} color="#5f4e81" lineWidth={1.25} />
      <Tower phase={phase} />
      <Endpoints />
      <Line points={paths[phase]} color="#b3f19c" lineWidth={1.6} />
      {!reducedMotion && <Packet points={paths[phase]} key={phase} />}
    </Canvas>
  );
}
