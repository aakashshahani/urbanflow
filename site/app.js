// UrbanFlow site: every number comes from the JSON the pipeline exported
// (scripts/export_site_data.py), nothing is typed in by hand.
import * as d3 from "https://cdn.jsdelivr.net/npm/d3@7.9.0/+esm";
import * as topojson from "https://cdn.jsdelivr.net/npm/topojson-client@3.1.0/+esm";

const css = (name) => getComputedStyle(document.documentElement).getPropertyValue(name).trim();
const dark = () => window.matchMedia("(prefers-color-scheme: dark)").matches;
const fmt = d3.format(",");
const hourLabel = (h) => (h === 0 ? "midnight" : h === 12 ? "noon" : h < 12 ? `${h} am` : `${h - 12} pm`);

const [topo, zoneHours, zones, cityHours, totals] = await Promise.all(
  ["zones.topo.json", "zone_hours.json", "zones.json", "city_hours.json", "totals.json"]
    .map((f) => fetch(`data/${f}`).then((r) => r.json())),
);
const zoneById = new Map(zones.map((z) => [String(z.zone_id), z]));
const total = totals[0];

for (const el of document.querySelectorAll("[data-total], [data-trips]")) el.textContent = fmt(total.trips);

// ---------------------------------------------------------------- the map
const state = { hour: 18, day: "wd", playing: false };
const svg = d3.select("#map");
const geo = topojson.feature(topo, topo.objects[Object.keys(topo.objects)[0]]);
const W = 800, H = 800;
svg.attr("viewBox", `0 0 ${W} ${H}`);
const projection = d3.geoMercator().fitExtent([[10, 10], [W - 10, H - 10]], geo);
const path = d3.geoPath(projection);

// One colour scale for every hour and day type, so a darker zone always means more
// trips and the animation never rescales under you. Square-root, because Midtown
// is a hundred times busier than most of Queens.
const peak = d3.max(Object.values(zoneHours), (z) => d3.max([...z.wd, ...z.we]));
const rampLight = ["#fbf1cc", "#f4d679", "#ebb21a", "#c78400", "#7d4c00"];
const rampDark = ["#3a3320", "#6b5418", "#a77a06", "#e0a800", "#ffd95a"];
const color = d3.scaleSequentialSqrt([0, peak], d3.interpolateRgbBasis(dark() ? rampDark : rampLight));
const value = (id) => {
  const z = zoneHours[id];
  return z ? z[state.day][state.hour] : 0;
};

const zonesSel = svg.append("g").selectAll("path")
  .data(geo.features)
  .join("path")
  .attr("d", path)
  .attr("data-id", (f) => f.properties.id)
  .attr("tabindex", 0)
  .attr("role", "img")
  .attr("aria-label", (f) => {
    const z = zoneById.get(String(f.properties.id));
    return z ? `${z.zone_name}, ${z.borough}` : `Zone ${f.properties.id}`;
  });

const tip = d3.select("#tip");
const wrap = document.querySelector(".map-wrap");
// Under one trip a day, an hourly average is noise, so those zones get a count instead.
const LOW_MONTH_TRIPS = 31;
function showTip(f, x, y) {
  const id = String(f.properties.id);
  const z = zoneById.get(id);
  const hours = zoneHours[id]?.[state.day] ?? [];
  const busiest = hours.length ? d3.maxIndex(hours) : null;
  const low = !z || z.trips < LOW_MONTH_TRIPS;
  tip.html(
    `<b>${z ? z.zone_name : "Zone " + id}</b> <span class="sub">${z ? z.borough : ""}</span><br>` +
    (low
      ? `fewer than ${LOW_MONTH_TRIPS} trips in January`
      : `${fmt(Math.round(value(id)))} pickups an hour at ${hourLabel(state.hour)}` +
        (busiest !== null && hours[busiest] > 0 ? `<br><span class="sub">busiest at ${hourLabel(busiest)}</span>` : "")),
  )
    .style("left", `${Math.max(0, Math.min(x + 14, wrap.clientWidth - 250))}px`)
    .style("top", `${y + 14}px`)
    .style("opacity", 1);
}
const hideTip = () => tip.style("opacity", 0);
zonesSel
  .on("mousemove click", (event, f) => {
    const [x, y] = d3.pointer(event, wrap);
    showTip(f, x, y);
  })
  .on("focus", (event, f) => {
    // keyboard: anchor the tooltip on the zone itself
    const box = event.currentTarget.getBoundingClientRect(), outer = wrap.getBoundingClientRect();
    showTip(f, box.left - outer.left + box.width / 2, box.top - outer.top + box.height / 2);
  })
  .on("mouseleave blur", hideTip);

function legend() {
  const stops = d3.range(0, 1.0001, 0.1).map((t) => color(peak * t * t)).join(",");
  document.getElementById("legend").innerHTML =
    `<span>0</span><span class="ramp" style="background:linear-gradient(90deg,${stops})"></span>` +
    `<span>${fmt(Math.round(peak))} pickups an hour</span>`;
}

function render() {
  zonesSel.attr("fill", (f) => {
    const v = value(String(f.properties.id));
    return v > 0 ? color(v) : css("--zone-empty");
  });
  const label = hourLabel(state.hour);
  document.getElementById("hour-label").textContent = label;
  document.getElementById("hour").value = state.hour;
  const dayWord = state.day === "wd" ? "a weekday" : "a weekend day";
  document.getElementById("rank-title").textContent = `Busiest zones at ${label} on ${dayWord}`;
  const top = Object.entries(zoneHours)
    .map(([id, z]) => ({ id, v: z[state.day][state.hour] }))
    .sort((a, b) => b.v - a.v)
    .slice(0, 8);
  document.getElementById("rank").innerHTML = top.map(({ id, v }) => {
    const z = zoneById.get(id);
    return `<li><span>${z ? z.zone_name : id} <span class="boro">${z ? z.borough : ""}</span></span><span>${fmt(Math.round(v))}</span></li>`;
  }).join("");
}

document.getElementById("hour").addEventListener("input", (e) => {
  state.hour = Number(e.target.value);
  render();
});
for (const b of document.querySelectorAll(".seg button")) {
  b.addEventListener("click", () => {
    state.day = b.dataset.day;
    for (const o of document.querySelectorAll(".seg button")) o.setAttribute("aria-pressed", String(o === b));
    render();
  });
}
let timer = null;
const playBtn = document.getElementById("play");
playBtn.addEventListener("click", () => {
  state.playing = !state.playing;
  playBtn.setAttribute("aria-pressed", String(state.playing));
  playBtn.textContent = state.playing ? "Pause" : "Play the day";
  if (state.playing) {
    timer = setInterval(() => {
      state.hour = (state.hour + 1) % 24;
      render();
    }, 700);
  } else clearInterval(timer);
});

legend();
render();

// ------------------------------------------------- the city's day, two lines
const citySum = (day) => d3.range(24).map((h) =>
  d3.sum(Object.values(zoneHours), (z) => z[day][h]));
const wd = citySum("wd"), we = citySum("we");
const wdPeak = d3.maxIndex(wd);
document.querySelector("[data-wd-peak]").textContent = hourLabel(wdPeak);
document.querySelector("[data-wd-peak-n]").textContent = fmt(Math.round(wd[wdPeak] / 50) * 50);
document.querySelector("[data-trough]").textContent = fmt(Math.round(wd[d3.minIndex(wd)] / 10) * 10);
{
  const ratio = we[0] / wd[0];
  const words = ["", "", "twice", "three times", "four times", "five times"];
  document.querySelector("[data-midnight]").textContent =
    ratio >= 1.8 && Math.round(ratio) < words.length ? `about ${words[Math.round(ratio)]}` : `${ratio.toFixed(1)}×`;
}

// Charts are drawn at the width they're shown at, so text stays readable on a phone.
const chartWidth = (sel) => Math.max(320, Math.min(900, document.querySelector(sel).clientWidth || 760));

function dayChart() {
  const w = chartWidth("#day .chart"), h = w < 500 ? 280 : 340, m = { t: 34, r: 92, b: 34, l: 46 };
  const s = d3.select("#daychart").attr("viewBox", `0 0 ${w} ${h}`);
  const x = d3.scaleLinear([0, 23], [m.l, w - m.r]);
  const y = d3.scaleLinear([0, d3.max([...wd, ...we]) * 1.08], [h - m.b, m.t]).nice();
  s.append("g").attr("class", "grid").selectAll("line").data(y.ticks(5)).join("line")
    .attr("x1", m.l).attr("x2", w - m.r).attr("y1", y).attr("y2", y);
  s.append("g").attr("class", "axis").attr("transform", `translate(0,${h - m.b})`)
    .call(d3.axisBottom(x).tickValues(w < 500 ? [0, 6, 12, 18] : [0, 3, 6, 9, 12, 15, 18, 21])
      .tickFormat(hourLabel).tickSize(0).tickPadding(10))
    .call((g) => g.select(".domain").remove());
  s.append("g").attr("class", "axis").attr("transform", `translate(${m.l},0)`)
    .call(d3.axisLeft(y).ticks(5).tickFormat(d3.format("~s")).tickSize(0).tickPadding(8))
    .call((g) => g.select(".domain").remove());
  s.append("text").attr("x", m.l).attr("y", 14).text("Pickups an hour, citywide");
  const line = d3.line().x((_, i) => x(i)).y(y).curve(d3.curveMonotoneX);
  const series = [["Weekdays", wd, css("--weekday")], ["Weekends", we, css("--weekend")]];
  for (const [name, data, c] of series) {
    s.append("path").attr("d", line(data)).attr("fill", "none").attr("stroke", c).attr("stroke-width", 2.5);
    s.append("text").attr("class", "label").attr("x", w - m.r + 8).attr("y", y(data[23]) + 4)
      .style("fill", c).text(name);
  }
  const hover = s.append("g").style("display", "none");
  hover.append("line").attr("y1", m.t).attr("y2", h - m.b).attr("stroke", css("--ink-3"));
  const dots = series.map(([, , c]) => hover.append("circle").attr("r", 5).attr("fill", c)
    .attr("stroke", css("--panel")).attr("stroke-width", 2));
  const t = d3.select("#daytip");
  s.append("rect").attr("x", m.l).attr("y", m.t).attr("width", w - m.l - m.r).attr("height", h - m.t - m.b)
    .attr("fill", "transparent")
    .on("mousemove", (event) => {
      const i = Math.max(0, Math.min(23, Math.round(x.invert(d3.pointer(event)[0]))));
      hover.style("display", null).select("line").attr("x1", x(i)).attr("x2", x(i));
      dots.forEach((d, k) => d.attr("cx", x(i)).attr("cy", y(series[k][1][i])));
      const [px, py] = d3.pointer(event, document.querySelector("#day .chart"));
      t.html(`<b>${hourLabel(i)}</b><br>Weekdays ${fmt(Math.round(wd[i]))}<br>Weekends ${fmt(Math.round(we[i]))}`)
        .style("left", `${px + 14}px`).style("top", `${py}px`).style("opacity", 1);
    })
    .on("mouseleave", () => { hover.style("display", "none"); t.style("opacity", 0); });
}
dayChart();

// --------------------------------------------- the month, and its weather
const month = cityHours.map((r) => ({
  t: new Date(r.hour.replace(" ", "T").slice(0, 19)),
  trips: r.trips,
  rain: r.precip_mm ?? 0,
  temp: r.temp_c,
}));

// Rainy vs dry hours at the same hour of day and day type, so the commute curve
// doesn't masquerade as a weather effect.
{
  const cells = d3.groups(month, (d) => d.t.getHours(), (d) => d.t.getDay() % 6 === 0);
  const ratios = [];
  for (const [, byType] of cells) {
    for (const [, rows] of byType) {
      const wet = rows.filter((d) => d.rain > 0), dry = rows.filter((d) => d.rain === 0);
      if (wet.length >= 2 && dry.length >= 5) ratios.push(d3.mean(wet, (d) => d.trips) / d3.mean(dry, (d) => d.trips));
    }
  }
  const change = d3.mean(ratios) - 1;
  document.querySelector("[data-rain]").textContent =
    `${Math.abs(Math.round(change * 100))}% ${change < 0 ? "fewer" : "more"}`;
  document.querySelector("[data-wet]").textContent = fmt(month.filter((d) => d.rain > 0).length);
}

function monthCharts() {
  const w = chartWidth("#weather .chart"), m = { l: 46, r: 16 };
  const x = d3.scaleTime(d3.extent(month, (d) => d.t), [m.l, w - m.r]);
  const t = d3.select("#monthtip");
  const host = document.querySelector("#weather .chart");

  const h1 = 230, top = 30, bot = 10;
  const s1 = d3.select("#trips-month").attr("viewBox", `0 0 ${w} ${h1}`);
  const y1 = d3.scaleLinear([0, d3.max(month, (d) => d.trips) * 1.05], [h1 - bot, top]).nice();
  s1.append("g").attr("class", "grid").selectAll("line").data(y1.ticks(4)).join("line")
    .attr("x1", m.l).attr("x2", w - m.r).attr("y1", y1).attr("y2", y1);
  s1.append("g").attr("class", "axis").attr("transform", `translate(${m.l},0)`)
    .call(d3.axisLeft(y1).ticks(4).tickFormat(d3.format("~s")).tickSize(0).tickPadding(8))
    .call((g) => g.select(".domain").remove());
  s1.append("text").attr("x", m.l).attr("y", 14).text("Pickups each hour, January 2024");
  s1.append("path").attr("fill", "none").attr("stroke", css("--weekday")).attr("stroke-width", 1.4)
    .attr("d", d3.line().x((d) => x(d.t)).y((d) => y1(d.trips))(month));

  const h2 = 120;
  const s2 = d3.select("#rain-month").attr("viewBox", `0 0 ${w} ${h2}`);
  const y2 = d3.scaleLinear([0, Math.max(1, d3.max(month, (d) => d.rain))], [h2 - 28, 22]).nice();
  s2.append("text").attr("x", m.l).attr("y", 12).text("Precipitation each hour (mm)");
  s2.append("g").attr("class", "axis").attr("transform", `translate(${m.l},0)`)
    .call(d3.axisLeft(y2).ticks(2).tickSize(0).tickPadding(8)).call((g) => g.select(".domain").remove());
  const bw = Math.max(1, (w - m.l - m.r) / month.length);
  s2.append("g").selectAll("rect").data(month.filter((d) => d.rain > 0)).join("rect")
    .attr("x", (d) => x(d.t)).attr("width", bw).attr("y", (d) => y2(d.rain))
    .attr("height", (d) => y2(0) - y2(d.rain)).attr("fill", css("--rain"));
  s2.append("g").attr("class", "axis").attr("transform", `translate(0,${h2 - 28})`)
    .call(d3.axisBottom(x).ticks(d3.timeWeek.every(1)).tickFormat(d3.timeFormat("%b %-d")).tickSize(0).tickPadding(8))
    .call((g) => g.select(".domain").remove());

  for (const s of [s1, s2]) {
    s.append("rect").attr("x", m.l).attr("y", 0).attr("width", w - m.l - m.r).attr("height", s === s1 ? h1 : h2)
      .attr("fill", "transparent")
      .on("mousemove", (event) => {
        const when = x.invert(d3.pointer(event)[0]);
        const d = month[Math.max(0, Math.min(month.length - 1, d3.bisector((r) => r.t).center(month, when)))];
        const [px, py] = d3.pointer(event, host);
        t.html(`<b>${d3.timeFormat("%a %b %-d, %-I %p")(d.t)}</b><br>${fmt(d.trips)} pickups` +
               `<br><span class="sub">${d.rain > 0 ? d.rain + " mm rain" : "dry"}, ${d.temp}°C</span>`)
          .style("left", `${Math.min(px + 14, host.clientWidth - 200)}px`).style("top", `${py}px`).style("opacity", 1);
      })
      .on("mouseleave", () => t.style("opacity", 0));
  }
}
monthCharts();
