import { StrictMode, useEffect, useRef, useState } from "react";
import { createRoot } from "react-dom/client";
import "@fontsource/alegreya-sans/400.css";
import "@fontsource/alegreya-sans/400-italic.css";
import "@fontsource/alegreya-sans/700.css";
import "@fontsource/alegreya-sans/800.css";
import "./style.css";
import { Chart } from "./Chart";
import { ago, air, alertTitle, cityName, hazards, headline, type Alert, type City, type FloodRisk, type Source } from "./data";
import { History } from "./History";
import { Staffs } from "./Staffs";
import { useLive } from "./useLive";

const FEEDS: Record<string, string> = {
  "open-meteo": "Weather and air", "uk-ea": "English rivers", usgs: "Earthquakes", "usgs-nwis": "US rivers", noaa: "US tides",
  tfl: "London roads", gdacs: "Disaster alerts", eonet: "Wildfires and storms",
};

/** The chosen city lives in the address, so a city can be linked to and the back button works. */
function useCity(): [string | null, (id: string | null) => void] {
  const read = () => decodeURIComponent(/^#\/city\/(.+)$/.exec(location.hash)?.[1] ?? "") || null;
  const [id, setId] = useState(read);
  useEffect(() => {
    const changed = () => setId(read());
    addEventListener("hashchange", changed);
    return () => removeEventListener("hashchange", changed);
  }, []);
  return [id, (next) => { location.hash = next ? `/city/${encodeURIComponent(next)}` : "/"; }];
}

function useNow() {
  const [now, setNow] = useState(Date.now);
  useEffect(() => { const t = setInterval(() => setNow(Date.now()), 30_000); return () => clearInterval(t); }, []);
  return now;
}

function AirMark({ aqi }: { aqi: number | null }) {
  return <span className={`mark air-${air(aqi)?.key ?? "none"}`}>{aqi === null ? "?" : Math.round(aqi)}</span>;
}

function CityPanel({ city, now, onBack }: { city: City; now: number; onBack: () => void }) {
  const level = air(city.aqi), near = hazards(city);
  const title = useRef<HTMLHeadingElement>(null);
  useEffect(() => title.current?.focus({ preventScroll: true }), [city.city]);
  return (
    <>
      <button className="back" onClick={onBack}>All cities</button>
      <h2 ref={title} tabIndex={-1}>{cityName(city.city)}</h2>
      <div className="reading">
        <AirMark aqi={city.aqi} />
        <p>{level ? <>Air: <strong>{level.words.toLowerCase()}</strong>, measured {ago(city.aqi_time!, now)}</> : "No air reading in the last 6 hours"}</p>
      </div>
      <h3>Nearby now</h3>
      {near.length ? <ul className="near">{near.map((n) => <li key={n}>{n}</li>)}</ul>
        : <p>No flood, storm, earthquake or fire nearby.</p>}
      <History city={city.city} />
    </>
  );
}

function CityList({ cities, onCity }: { cities: City[]; onCity: (id: string) => void }) {
  return (
    <>
      <h2>{cities.length} cities, most exposed first</h2>
      <ul className="cities">
        {cities.map((c) => (
          <li key={c.city}>
            <button onClick={() => onCity(c.city)}>
              <AirMark aqi={c.aqi} />
              <span><strong>{cityName(c.city)}</strong><small>{hazards(c).slice(0, 2).join("; ") || air(c.aqi)?.words || "No recent reading"}</small></span>
            </button>
          </li>
        ))}
      </ul>
    </>
  );
}

function AlertList({ alerts, now, limit }: { alerts: Alert[]; now: number; limit?: number }) {
  const [all, setAll] = useState(false);
  const shown = limit && !all ? alerts.slice(0, limit) : alerts;
  return (
    <>
      <ul className="alerts">
        {shown.map((a) => <li key={a.alert_id} className={a.severity}><strong>{alertTitle(a)}</strong><time dateTime={a.event_time}>{ago(a.event_time, now)}</time></li>)}
      </ul>
      {limit && alerts.length > limit && <button className="more" onClick={() => setAll(!all)}>{all ? "Show fewer" : `Show all ${alerts.length}`}</button>}
    </>
  );
}

function App() {
  const now = useNow();
  const cities = useLive<City[]>("/v1/cities");
  const alerts = useLive<{ items: Alert[] }>("/v1/alerts?limit=200");
  const floods = useLive<FloodRisk[]>("/v1/flood-risk");
  const sources = useLive<Source[]>("/v1/sources", 120_000);
  const [id, setId] = useCity();
  const [group, setGroup] = useState<Alert[] | null>(null);

  const city = cities.data?.find((c) => c.city === id) ?? null;
  const choose = (next: string | null) => { setGroup(null); setId(next); };
  const panel = useRef<HTMLElement>(null), opened = useRef(false);
  useEffect(() => {
    // What was chosen must be in sight: on a phone the list is long and the panel starts above it.
    if (!opened.current) { opened.current = true; return; }
    panel.current!.scrollTo(0, 0);
    if (panel.current!.getBoundingClientRect().top < 0) panel.current!.scrollIntoView();
  }, [id, group]);
  useEffect(() => { document.title = city ? `${cityName(city.city)}: hazards nearby` : "Hazards near cities"; }, [city]);

  return (
    <>
      {cities.error && (
        <p className="banner" role="alert">
          The data service cannot be reached ({cities.error}). {cities.at ? `This is the data of ${new Date(cities.at).toLocaleTimeString("en-GB", { hour: "2-digit", minute: "2-digit" })}.` : "Nothing can be shown yet."} Trying again every minute.
        </p>
      )}
      <header><h1>{cities.data ? headline(cities.data) : cities.error ? "No data yet." : "Reading the instruments…"}</h1></header>
      <main>
        <div className="world">
          <Chart cities={cities.data ?? []} alerts={alerts.data?.items ?? []} selected={city} onCity={choose} onAlerts={setGroup} />
          <p className={city ? "legend aside" : "legend"}>Numbers are the air quality index of each city. Dashed circles are alerts of the last 7 days.</p>
        </div>
        <aside className="panel" ref={panel}>
          {group ? (
            <><button className="back" onClick={() => setGroup(null)}>{city ? cityName(city.city) : "All cities"}</button>
              <h2>{group.length === 1 ? "Alert here" : `${group.length} alerts here`}</h2><AlertList alerts={group} now={now} /></>
          ) : city ? <CityPanel city={city} now={now} onBack={() => choose(null)} />
            : id && cities.data ? <><p>{cityName(id)} is not monitored.</p><button className="back" onClick={() => choose(null)}>All cities</button></>
            : cities.data ? <CityList cities={cities.data} onCity={choose} />
            : <p className="quiet">{cities.error ? "The cities appear here as soon as the data service answers." : "Loading the cities…"}</p>}
        </aside>
        <section className="rivers"><h2>Rivers around London</h2><Staffs gauges={floods.data} error={floods.error} /></section>
        <section className="log">
          <h2>Alerts of the last 7 days</h2>
          {alerts.data ? (alerts.data.items.length ? <AlertList alerts={alerts.data.items} now={now} limit={8} /> : <p className="quiet">None.</p>)
            : <p className="quiet">{alerts.error ? `The alerts cannot be loaded: ${alerts.error}.` : "Loading the alerts…"}</p>}
        </section>
      </main>
      <footer>
        <h2>How fresh this is</h2>
        <ul>{sources.data?.map((s) => <li key={s.source} className={s.minutes_since_fetch > 180 ? "late" : ""}>{FEEDS[s.source] ?? s.source}<span>{ago(s.last_fetch, now)}</span></li>)}</ul>
        <p>Air quality is a model estimate (CAMS through Open-Meteo), not a street sensor. Do not use this page to decide about your safety: follow your local authorities.
          Data: Open-Meteo, USGS, NOAA, UK Environment Agency, Transport for London, GDACS, NASA EONET. Coastlines: Natural Earth.</p>
      </footer>
    </>
  );
}

createRoot(document.getElementById("root")!).render(<StrictMode><App /></StrictMode>);
