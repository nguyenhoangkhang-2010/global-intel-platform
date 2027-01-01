import { geoMercator, geoPath } from "d3-geo";
import { useEffect, useMemo, useRef, useState } from "react";
import { feature } from "topojson-client";
import type { Topology } from "topojson-specification";
import landUrl from "world-atlas/land-50m.json?url";
import { air, cityName, cluster, placeLabels, type Alert, type City } from "./data";

const ZOOM = 6;
const TOP = 74, BOTTOM = -56;          // degrees of latitude the chart shows

function useSize() {
  const ref = useRef<HTMLDivElement>(null);
  const [size, setSize] = useState({ w: 0, h: 0 });
  useEffect(() => {
    const watch = new ResizeObserver(([e]) => e && setSize({ w: Math.round(e.contentRect.width), h: Math.round(e.contentRect.height) }));
    watch.observe(ref.current!);
    return () => watch.disconnect();
  }, []);
  return [ref, size] as const;
}

type Props = { cities: City[]; alerts: Alert[]; selected: City | null; onCity: (id: string) => void; onAlerts: (a: Alert[]) => void };

export function Chart({ cities, alerts, selected, onCity, onAlerts }: Props) {
  const [ref, { w, h }] = useSize();
  const [land, setLand] = useState<ReturnType<typeof feature> | null>(null);
  useEffect(() => {
    fetch(landUrl).then((r) => r.json()).then((t: Topology) => setLand(feature(t, t.objects.land!)), () => setLand(null));
  }, []);

  const project = useMemo(() => {
    const p = geoMercator().scale(w / (2 * Math.PI)).translate([w / 2, 0]);
    const top = p([0, TOP])![1], bottom = p([0, BOTTOM])![1];
    return p.translate([w / 2, (h - (bottom - top)) / 2 - top]);
  }, [w, h]);
  const shape = useMemo(() => (land && w ? geoPath(project)(land) ?? "" : ""), [land, project, w]);

  const at = (lon: number, lat: number) => project([lon, lat]) ?? [0, 0];
  const k = selected ? ZOOM : 1;
  const centre = selected ? at(selected.lon, selected.lat) : [w / 2, h / 2];
  const tx = w / 2 - centre[0]! * k, ty = h / 2 - centre[1]! * k;
  const place = (lon: number, lat: number) => { const [x, y] = at(lon, lat); return { x: x! * k + tx, y: y! * k + ty }; };

  const dots = cities.map((c) => ({ city: c, ...place(c.lon, c.lat) })).sort((a, b) => (b.city.aqi ?? -1) - (a.city.aqi ?? -1));
  const labels = placeLabels(dots, 32, 19, w);
  // Alerts about the air are the numbers themselves; drawing them twice would say nothing new.
  const rings = cluster(alerts.filter((a) => a.domain !== "air_quality").map((a) => ({ item: a, ...place(a.lon, a.lat) })), 26);
  const move = (x: number, y: number, scale = 1) => ({ transform: `translate(${x}px, ${y}px) scale(${scale})` });

  return (
    <div className="chart" ref={ref}>
      {w > 0 && (
        <svg width={w} height={h} role="img" aria-label="World chart of the monitored cities. The list beside it has the same information.">
          <path className="land moving" d={shape} style={move(tx, ty, k)} />
          {rings.map((g) => (
            <g key={g.items[0]!.alert_id} className="ring moving" style={move(g.x, g.y)} onClick={() => onAlerts(g.items)}>
              <title>{g.items.length === 1 ? "1 alert" : `${g.items.length} alerts`}</title>
              <circle r={g.items.length > 1 ? 15 : 11} />
              {g.items.length > 1 && <text y="-18">{g.items.length}</text>}
            </g>
          ))}
          {dots.map(({ city, x, y }, i) => {
            const level = air(city.aqi), label = labels[i];
            return (
              <g key={city.city} className={`city moving air-${level?.key ?? "none"}${selected?.city === city.city ? " chosen" : ""}`}
                style={move(x, y)} onClick={() => onCity(city.city)}>
                <title>{`${cityName(city.city)}: ${level ? `${Math.round(city.aqi!)}, ${level.words.toLowerCase()} air` : "no recent air reading"}`}</title>
                <circle r="14" className="hit" />
                <circle r="3.5" className="dot" />
                {label && (
                  <g transform={`translate(${label.dx} ${label.dy})`}>
                    <rect width="32" height="19" rx="2" />
                    <text x="16" y="14.5">{city.aqi === null ? "?" : Math.round(city.aqi)}</text>
                  </g>
                )}
              </g>
            );
          })}
        </svg>
      )}
    </div>
  );
}
