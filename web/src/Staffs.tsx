import { gaugeName, type FloodRisk } from "./data";

const H = 168, FULL = 2, W = 40;          // the staff shows a level of 0 to 2
const y = (level: number) => H - (Math.min(Math.max(level, 0), FULL) / FULL) * H;

/** A river gauge drawn as the board that stands in the river: the water covers it up to the present level. */
function Staff({ gauge }: { gauge: FloodRisk }) {
  const level = gauge.river_level_relative!;
  const over = level > 1, change = gauge.rel_change_3h;
  const words = over ? "above its normal range" : "within its normal range";
  const trend = change === null || Math.abs(change) < 0.03 ? "steady" : change > 0 ? "rising" : "falling";
  return (
    <li className={over ? "staff over" : "staff"}>
      <svg width={W + 34} height={H + 2} viewBox={`0 -1 ${W + 34} ${H + 2}`} aria-hidden="true">
        <rect className="board" width={W} height={H} />
        {Array.from({ length: 20 }, (_, i) => (
          <path key={i} className="tooth" d={`M0 ${H - ((i + 1) * H) / 20}h${i % 5 === 4 ? 30 : i % 2 ? 20 : 12}v${H / 40}H0z`} />
        ))}
        <rect className="water" x="-1" width={W + 2} y={y(level)} height={H - y(level)} />
        <line className="surface" x1="-1" x2={W + 1} y1={y(level)} y2={y(level)} />
        <path className="normal" d={`M${W + 5} ${y(1)}h5V${H}h-5`} />
      </svg>
      <p><strong>{gaugeName(gauge.station_id)}</strong><span>{words}, {trend}</span>
        {(gauge.warning_level ?? 0) >= 2 && <span className="warn">{(gauge.warning_level ?? 0) >= 3 ? "Flood warning nearby" : "Flood alert nearby"}</span>}</p>
    </li>
  );
}

export function Staffs({ gauges, error }: { gauges: FloodRisk[] | null; error: string | null }) {
  if (!gauges) return <p className="quiet">{error ? `The river gauges cannot be loaded: ${error}.` : "Loading the river gauges…"}</p>;
  const live = gauges.filter((g) => !g.is_stale && g.river_level_relative !== null)
    .sort((a, b) => b.river_level_relative! - a.river_level_relative!);
  if (!live.length) return <p className="quiet">No gauge has reported in the last 6 hours.</p>;
  const over = live.filter((g) => g.river_level_relative! > 1).length;
  return (
    <>
      <p className="lead">{over === 0 ? "Every river is within its normal range." : `${over} of ${live.length} gauges ${over === 1 ? "stands" : "stand"} above the normal range.`}{" "}
        The bracket beside each board is that river's normal range; these are the highest {Math.min(10, live.length)}.</p>
      <ul className="staffs">{live.slice(0, 10).map((g) => <Staff key={g.station_id} gauge={g} />)}</ul>
    </>
  );
}
