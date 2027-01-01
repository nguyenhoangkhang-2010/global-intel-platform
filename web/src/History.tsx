import { useEffect, useMemo, useRef, useState } from "react";
import { segments, ticks, type Hour } from "./data";
import { useLive } from "./useLive";

const METRICS = [
  { id: "aqi_us", tab: "Air quality", unit: "", zero: true },
  { id: "temperature", tab: "Temperature", unit: "°C", zero: false },
  { id: "precipitation", tab: "Rain", unit: " mm", zero: true },
] as const;
const H = 150, LEFT = 34, BOTTOM = 20, TOP = 8;
const DAY = 86_400_000;

export function History({ city }: { city: string }) {
  const [metric, setMetric] = useState<(typeof METRICS)[number]>(METRICS[0]);
  const from = useMemo(() => new Date(Math.floor(Date.now() / DAY) * DAY - 13 * DAY), [city]);
  const { data, error } = useLive<Hour[]>(
    `/v1/observations/hourly?station_id=${encodeURIComponent(city)}&metric=${metric.id}&from=${from.toISOString()}`, 300_000);
  return (
    <section className="history">
      <h3>Last 14 days</h3>
      <div className="tabs" role="group" aria-label="What to show">
        {METRICS.map((m) => <button key={m.id} aria-pressed={m === metric} onClick={() => setMetric(m)}>{m.tab}</button>)}
      </div>
      {error && !data ? <p className="quiet">The history cannot be loaded: {error}.</p>
        : !data ? <p className="quiet" style={{ height: H }}>Loading the history…</p>
        : data.length === 0 ? <p className="quiet">No readings in the last 14 days.</p>
        : <Plot hours={data} from={from.getTime()} unit={metric.unit} zero={metric.zero} name={metric.tab} />}
    </section>
  );
}

function Plot({ hours, from, unit, zero, name }: { hours: Hour[]; from: number; unit: string; zero: boolean; name: string }) {
  const box = useRef<HTMLDivElement>(null);
  const [w, setW] = useState(340);
  const [hover, setHover] = useState<Hour | null>(null);
  useEffect(() => {
    const watch = new ResizeObserver(([e]) => e && setW(e.contentRect.width));
    watch.observe(box.current!);
    return () => watch.disconnect();
  }, []);
  const values = hours.map((h) => h.avg_value);
  const marks = ticks(zero ? 0 : Math.min(...values), Math.max(...values, zero ? 1 : -Infinity));
  const low = marks[0]!, high = marks.at(-1)!;
  const x = (iso: string) => LEFT + ((Date.parse(iso) - from) / (14 * DAY)) * (w - LEFT - 6);
  const y = (v: number) => TOP + (1 - (v - low) / (high - low || 1)) * (H - TOP - BOTTOM);
  const when = (iso: string) => new Date(iso).toLocaleString("en-GB", { weekday: "short", day: "numeric", month: "short", hour: "2-digit", minute: "2-digit" });
  const show = (v: number) => `${v.toFixed(unit ? 1 : 0)}${unit}`;
  const nearest = (clientX: number) => {
    const px = clientX - box.current!.getBoundingClientRect().left;
    setHover(hours.reduce((a, b) => (Math.abs(x(b.bucket) - px) < Math.abs(x(a.bucket) - px) ? b : a)));
  };
  const last = hours.at(-1)!, parts = segments(hours);
  return (
    <div className="plot" ref={box} onPointerMove={(e) => nearest(e.clientX)} onPointerLeave={() => setHover(null)}>
      <svg width={w} height={H} role="img" aria-label={`${name}: ${show(Math.min(...values))} to ${show(Math.max(...values))}, latest ${show(last.avg_value)}`}>
        {marks.map((m) => <g key={m}><line className="grid" x1={LEFT} x2={w - 6} y1={y(m)} y2={y(m)} /><text className="axis" x={LEFT - 6} y={y(m) + 4} textAnchor="end">{m}</text></g>)}
        {[0, 7, 13].map((d) => <text key={d} className="axis" x={x(new Date(from + d * DAY).toISOString())} y={H - 4}>{new Date(from + d * DAY).toLocaleDateString("en-GB", { day: "numeric", month: "short", timeZone: "UTC" })}</text>)}
        {parts.map((s) => s.length === 1
          ? <circle key={s[0]!.bucket} className="single" r="2.2" cx={x(s[0]!.bucket)} cy={y(s[0]!.avg_value)} />
          : <polyline key={s[0]!.bucket} className="line" points={s.map((h) => `${x(h.bucket)},${y(h.avg_value)}`).join(" ")} />)}
        {hover && <circle className="hover" r="4" cx={x(hover.bucket)} cy={y(hover.avg_value)} />}
      </svg>
      <p className="readout">{hover ? `${when(hover.bucket)}: ${show(hover.avg_value)}` : `Latest, ${when(last.bucket)}: ${show(last.avg_value)}`}</p>
      {parts.length > 1 && <p className="quiet">Gaps are hours when nothing was recorded.</p>}
    </div>
  );
}
