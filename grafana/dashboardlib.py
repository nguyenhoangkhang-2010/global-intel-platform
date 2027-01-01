"""Small helpers that build Grafana dashboard JSON, so five dashboards stay consistent and a
structural mistake (duplicate panel id, overlapping panels, query without a datasource) is caught by
a test instead of by someone opening a broken dashboard. Standard library only.
"""
from __future__ import annotations

from typing import Any

PG = {"type": "grafana-postgresql-datasource", "uid": "gip-pg"}
PROM = {"type": "prometheus", "uid": "gip-prom"}

# Colours: the US EPA air-quality scale, and a calm-to-alarming scale used for risk.
EPA_STEPS = [
    {"color": "green", "value": None}, {"color": "yellow", "value": 51}, {"color": "orange", "value": 101},
    {"color": "red", "value": 151}, {"color": "purple", "value": 201}, {"color": "dark-red", "value": 301},
]
RISK_STEPS = [
    {"color": "green", "value": None}, {"color": "yellow", "value": 1},
    {"color": "orange", "value": 3}, {"color": "red", "value": 6},
]


def steps(*pairs: tuple[str, float | None]) -> dict:
    return {"mode": "absolute", "steps": [{"color": c, "value": v} for c, v in pairs]}


def sql(raw: str, fmt: str = "table", ref: str = "A") -> dict:
    return {"refId": ref, "format": fmt, "rawQuery": True, "editorMode": "code", "rawSql": " ".join(raw.split())}


class Dashboard:
    def __init__(self, uid: str, title: str, time_from: str = "now-7d", refresh: str = "1m", tags: list[str] | None = None):
        self.uid, self.title, self.time_from, self.refresh = uid, title, time_from, refresh
        self.tags = ["gip", *(tags or [])]
        self.panels: list[dict] = []
        self.variables: list[dict] = []
        self._next_id = 1

    # ------------------------------------------------------------------ variables
    def query_variable(self, name: str, label: str, query: str, default: list[str] | None = None, multi: bool = False) -> None:
        var: dict[str, Any] = {
            "name": name, "label": label, "type": "query", "datasource": PG, "query": " ".join(query.split()),
            "refresh": 1, "multi": multi, "includeAll": False, "sort": 1,
        }
        if default:
            var["current"] = {"selected": True, "text": default if multi else default[0], "value": default if multi else default[0]}
        self.variables.append(var)

    # ------------------------------------------------------------------ panels
    def _add(self, panel: dict, x: int, y: int, w: int, h: int, description: str | None) -> dict:
        panel["id"] = self._next_id
        self._next_id += 1
        panel["gridPos"] = {"x": x, "y": y, "w": w, "h": h}
        if description:
            panel["description"] = description
        self.panels.append(panel)
        return panel

    def stat(self, title: str, query: str, x: int, y: int, w: int = 4, h: int = 4, *, unit: str = "short",
             thresholds: dict | None = None, decimals: int | None = None, description: str | None = None,
             text_mode: str = "auto", color_mode: str = "background", strings: bool = False) -> dict:
        """strings=True: the query returns text (e.g. a city name); Grafana only shows string fields when asked to."""
        defaults: dict[str, Any] = {"unit": unit, "color": {"mode": "thresholds"},
                                    "thresholds": thresholds or steps(("green", None))}
        if decimals is not None:
            defaults["decimals"] = decimals
        return self._add({
            "type": "stat", "title": title, "datasource": PG, "targets": [sql(query)],
            "fieldConfig": {"defaults": defaults, "overrides": []},
            "options": {"colorMode": color_mode, "graphMode": "none", "textMode": text_mode,
                        "reduceOptions": {"calcs": ["lastNotNull"], "fields": "/.*/" if strings else "", "values": False}},
        }, x, y, w, h, description)

    def table(self, title: str, query: str, x: int, y: int, w: int, h: int, *, overrides: list[dict] | None = None,
              description: str | None = None) -> dict:
        return self._add({
            "type": "table", "title": title, "datasource": PG, "targets": [sql(query)],
            "fieldConfig": {"defaults": {"custom": {"align": "auto", "cellOptions": {"type": "auto"}}}, "overrides": overrides or []},
            "options": {"showHeader": True},
        }, x, y, w, h, description)

    def timeseries(self, title: str, query: str, x: int, y: int, w: int, h: int, *, unit: str = "none",
                   bars: bool = False, stacked: bool = False, threshold_lines: dict | None = None,
                   description: str | None = None, decimals: int | None = None,
                   colours: dict[str, str] | None = None) -> dict:
        """colours: fixed colour per series name, so 'high' is red in every chart that shows it."""
        custom: dict[str, Any] = {"lineWidth": 1, "showPoints": "never", "fillOpacity": 10}
        if bars:
            custom.update({"drawStyle": "bars", "fillOpacity": 70, "lineWidth": 1})
        if stacked:
            custom["stacking"] = {"mode": "normal", "group": "A"}
        if threshold_lines:
            custom["thresholdsStyle"] = {"mode": "line"}
        defaults: dict[str, Any] = {"unit": unit, "custom": custom}
        if threshold_lines:
            defaults["thresholds"] = threshold_lines
        if decimals is not None:
            defaults["decimals"] = decimals
        return self._add({
            "type": "timeseries", "title": title, "datasource": PG, "targets": [sql(query, "time_series")],
            "fieldConfig": {"defaults": defaults, "overrides": [
                {"matcher": {"id": "byName", "options": name}, "properties": [{"id": "color", "value": {"mode": "fixed", "fixedColor": c}}]}
                for name, c in (colours or {}).items()]},
            "options": {"legend": {"displayMode": "list", "placement": "bottom"}, "tooltip": {"mode": "multi"}},
        }, x, y, w, h, description)

    def bargauge(self, title: str, query: str, x: int, y: int, w: int, h: int, *, unit: str = "none",
                 thresholds: dict | None = None, max_value: float | None = None, description: str | None = None) -> dict:
        defaults: dict[str, Any] = {"unit": unit, "color": {"mode": "thresholds"}, "thresholds": thresholds or steps(("green", None))}
        if max_value is not None:
            defaults["max"] = max_value
        defaults["min"] = 0
        return self._add({
            "type": "bargauge", "title": title, "datasource": PG, "targets": [sql(query)],
            "fieldConfig": {"defaults": defaults, "overrides": []},
            "options": {"orientation": "horizontal", "displayMode": "gradient", "showUnfilled": True,
                        "reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": True}},
        }, x, y, w, h, description)

    def barchart(self, title: str, query: str, x: int, y: int, w: int, h: int, *, x_field: str,
                 description: str | None = None, color: str = "blue") -> dict:
        return self._add({
            "type": "barchart", "title": title, "datasource": PG, "targets": [sql(query)],
            "fieldConfig": {"defaults": {"color": {"mode": "fixed", "fixedColor": color}, "custom": {"fillOpacity": 80}}, "overrides": []},
            "options": {"xField": x_field, "legend": {"showLegend": False}, "orientation": "horizontal"},
        }, x, y, w, h, description)

    def geomap(self, title: str, layers: list[dict], x: int, y: int, w: int, h: int, *, lat: float, lon: float,
               zoom: float, overrides: list[dict] | None = None, description: str | None = None) -> dict:
        """layers: [{"query": sql, "name": str, "size_field": str|None, "color_field": str|None,
                     "color": str, "size": (min, max) | fixed number, "thresholds": {...}|None}]"""
        targets, map_layers, ovr = [], [], list(overrides or [])
        for i, layer in enumerate(layers):
            ref = chr(ord("A") + i)
            targets.append(sql(layer["query"], ref=ref))
            size = layer.get("size", 8)
            size_cfg: dict[str, Any] = {"fixed": size if isinstance(size, (int, float)) else 8}
            if layer.get("size_field"):
                lo, hi = size if isinstance(size, tuple) else (5, 18)
                size_cfg.update({"field": layer["size_field"], "min": lo, "max": hi})
            color_cfg: dict[str, Any] = {"fixed": layer.get("color", "dark-green")}
            if layer.get("color_field"):
                color_cfg["field"] = layer["color_field"]
                ovr.append({"matcher": {"id": "byName", "options": layer["color_field"]}, "properties": [
                    {"id": "color", "value": {"mode": "thresholds"}},
                    {"id": "thresholds", "value": layer.get("thresholds") or steps(("green", None), ("red", 1))}]})
            map_layers.append({
                "type": "markers", "name": layer["name"], "tooltip": True,
                "filterData": {"id": "byRefId", "options": ref},
                "location": {"mode": "coords", "latitude": "lat", "longitude": "lon"},
                "config": {"showLegend": True, "style": {"size": size_cfg, "color": color_cfg, "opacity": 0.8}},
            })
        return self._add({
            "type": "geomap", "title": title, "datasource": PG, "targets": targets,
            "fieldConfig": {"defaults": {}, "overrides": ovr},
            "options": {"view": {"id": "coords", "lat": lat, "lon": lon, "zoom": zoom},
                        "basemap": {"type": "osm-standard", "name": "Basemap"}, "layers": map_layers,
                        "controls": {"showZoom": True, "mouseWheelZoom": True, "showAttribution": True},
                        "tooltip": {"mode": "details"}},
        }, x, y, w, h, description)

    def text(self, title: str, markdown: str, x: int, y: int, w: int, h: int) -> dict:
        return self._add({"type": "text", "title": title, "options": {"mode": "markdown", "content": markdown}}, x, y, w, h, None)

    # ------------------------------------------------------------------ output
    def build(self) -> dict:
        return {
            "uid": self.uid, "title": self.title, "tags": self.tags, "timezone": "utc", "schemaVersion": 39,
            "version": 1, "refresh": self.refresh, "editable": True,
            "time": {"from": self.time_from, "to": "now"},
            "templating": {"list": self.variables},
            "links": [{"type": "dashboards", "title": "GIP dashboards", "tags": ["gip"], "asDropdown": True,
                       "includeVars": False, "keepTime": True, "icon": "external link"}],
            "panels": self.panels,
        }


def colour_cells(field: str, mapping: dict[str, str]) -> dict:
    """Override that colours the TEXT of a string column by value (e.g. severity, risk level)."""
    return {"matcher": {"id": "byName", "options": field}, "properties": [
        {"id": "custom.cellOptions", "value": {"type": "color-text"}},
        {"id": "mappings", "value": [{"type": "value", "options": {
            value: {"color": colour, "index": i} for i, (value, colour) in enumerate(mapping.items())}}]}]}


def colour_scale(field: str, scale: dict, background: bool = True) -> dict:
    """Override that colours a NUMERIC column by thresholds."""
    return {"matcher": {"id": "byName", "options": field}, "properties": [
        {"id": "custom.cellOptions", "value": {"type": "color-background" if background else "color-text"}},
        {"id": "thresholds", "value": scale}, {"id": "color", "value": {"mode": "thresholds"}}]}


SEVERITY_COLOURS = {"critical": "red", "warning": "orange", "info": "blue"}
RISK_COLOURS = {"high": "red", "elevated": "orange", "watch": "yellow", "normal": "green", "no_data": "text"}


def validate(dashboards: list[dict]) -> list[str]:
    """Structural problems across a set of built dashboards (empty list = fine)."""
    problems: list[str] = []
    uids, titles = set(), set()
    for d in dashboards:
        name = d["title"]
        if d["uid"] in uids:
            problems.append(f"{name}: duplicate dashboard uid {d['uid']}")
        if d["title"] in titles:
            problems.append(f"{name}: duplicate dashboard title")
        uids.add(d["uid"])
        titles.add(d["title"])
        ids, boxes = set(), []
        for p in d["panels"]:
            pid, g = p["id"], p["gridPos"]
            if pid in ids:
                problems.append(f"{name}: duplicate panel id {pid}")
            ids.add(pid)
            if g["x"] < 0 or g["w"] <= 0 or g["x"] + g["w"] > 24 or g["h"] <= 0:
                problems.append(f"{name}: panel '{p['title']}' does not fit the 24-column grid {g}")
            for other_title, o in boxes:
                if g["x"] < o["x"] + o["w"] and o["x"] < g["x"] + g["w"] and g["y"] < o["y"] + o["h"] and o["y"] < g["y"] + g["h"]:
                    problems.append(f"{name}: panels '{p['title']}' and '{other_title}' overlap")
            boxes.append((p["title"], g))
            for t in p.get("targets", []):
                if "rawSql" in t and not p.get("datasource"):
                    problems.append(f"{name}: panel '{p['title']}' has a query but no datasource")
                if "rawSql" in t and t["rawSql"].count("'") % 2:
                    problems.append(f"{name}: panel '{p['title']}' has an unbalanced quote in its SQL")
    return problems
