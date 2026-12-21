// Equirectangular overview. Route curves are schematic, not flight tracks.
const load = async (name) => (await fetch('/' + name + '.json')).json()
const geography = Promise.all([load('atlas'), load('airports')])
const offset = {
  KUL: [-16, -9],
  SIN: [16, -2],
  CGK: [-12, 19],
  BKK: [-15, -5],
  ICN: [-11, -10],
  HND: [12, 3],
  LHR: [-4, 21],
  DXB: [-14, 0],
  SYD: [-12, -8],
}
const point = ([x, y]) => [x, -y]
const path = (lines) => lines.map((line) => 'M' + line.map((pt) => point(pt).join(',')).join('L')).join('')
let terrain
export async function drawMap(host, routes, big, icon) {
  const [atlas, airports] = await geography
  if (!host.isConnected) return
  if (!terrain) terrain = { land: path(atlas.land), borders: path(atlas.borders) }
  const active = [...new Set(routes.flatMap((r) => [r.origin, r.destination]))].filter((c) => airports[c])
  if (!active.length) {
    host.innerHTML = '<p class="empty">No operated flights in this selection.</p>'
    return
  }
  let zoom = 1,
    pan = [0, 0],
    drag
  const controls =
    '<div class="maptools">' +
    ['plus', 'minus', 'scan']
      .map(
        (s, i) =>
          '<button class="icon" aria-label="' +
          ['Zoom in', 'Zoom out', 'Fit routes'][i] +
          '" data-zoom="' +
          s +
          '">' +
          icon(s) +
          '</button>',
      )
      .join('') +
    '</div>'
  host.innerHTML =
    '<svg aria-label="Geographic route map"></svg><div class="maplegend"><i class="mint"></i> Airport <span></span> Route</div>' +
    controls
  const svg = host.querySelector('svg')
  const subset = big && active.length < 6
  let minX = 180,
    maxX = -180,
    minY = 90,
    maxY = -90
  for (const code of active) {
    const [x, y] = point(airports[code])
    minX = Math.min(minX, x)
    maxX = Math.max(maxX, x)
    minY = Math.min(minY, y)
    maxY = Math.max(maxY, y)
  }
  const outline =
    Array.from({ length: 73 }, (_, i) => 'M' + (10 * i - 360) + ' -90v180').join('') +
    Array.from({ length: 19 }, (_, i) => 'M-360 ' + (10 * i - 90) + 'h720').join('')
  function render() {
    if (!host.isConnected || host.clientWidth < 80) return
    const w = host.clientWidth,
      h = host.clientHeight
    const k =
      zoom *
      Math.min(
        (w - 68) / Math.max(maxX - minX, subset ? 16 : 148),
        (h - (w < 540 ? 115 : 64)) / Math.max(maxY - minY, subset ? 12 : 86),
      )
    const x = w / 2 - ((maxX + minX) / 2) * k + pan[0],
      y = h / 2 - ((maxY + minY) / 2) * k + pan[1] + (w < 540 ? -7 : 5)
    svg.setAttribute('viewBox', '0 0 ' + w + ' ' + h)
    const pos = (code) => {
      const [a, b] = point(airports[code])
      return [x + a * k, y + b * k]
    }
    const lines = routes
      .filter((r) => active.includes(r.origin) && active.includes(r.destination))
      .map((r, i) => {
        const [a, b] = pos(r.origin),
          [c, d] = pos(r.destination)
        const len = Math.hypot(a - c, b - d)
        const rise = Math.min(len * 0.32, h * 0.31, Math.max(8, (b + d) / 2 - 12))
        const cx = (a + c) / 2 + ((d - b) / len) * rise * 0.55
        const cy = (b + d) / 2 - rise * (Math.abs(a - c) / len + 0.3)
        const track = 'M' + a + ' ' + b + 'Q' + cx + ' ' + cy + ' ' + c + ' ' + d
        const t = 0.52,
          u = 1 - t
        const plane =
          i < 12 && len > 140 && (i % 2 || routes.length < 5)
            ? `<path transform="translate(${a * u * u + 2 * u * t * cx + c * t * t} ${b * u * u + 2 * u * t * cy + d * t * t}) rotate(${(Math.atan2(u * (cy - b) + t * (d - cy), u * (cx - a) + t * (c - cx)) * 180) / Math.PI})" d="M8 0Q7 -1.6 2 -1.4L-2 -7H-4L-2.5 -1.2L-6 -1L-7 -3H-8L-7 0L-8 3H-7L-6 1L-2.5 1.2L-4 7H-2L2 1.4Q7 1.6 8 0" fill="#e4f5ff"/>`
            : ''
        return `<g class="arc" data-route="${r.origin}-${r.destination}" data-tip="${r.origin} → ${r.destination} · ${r.operated} flights · ${r.passengers.toLocaleString()} boardings">
    <path d="${track}" stroke="transparent" stroke-width="10" fill="none"/>
    <path class="flight" d="${track}" fill="none" stroke="${i % 4 === 3 ? '#ae9eff' : '#62b4ff'}" stroke-width="${1 + (0.6 * r.passengers) / Math.max(1, ...routes.map((v) => v.passengers))}" opacity="${i < 10 ? 0.95 : 0.65}"/>${plane}</g>`
      })
    const nodes = active.map((code) => {
      const [a, b] = pos(code)
      let [dx, dy] = offset[code] || [13, 3]
      if (a + dx < 30 && dx < 0) dx = 11
      if (a + dx > w - 28 && dx > 0) dx = -11
      const n = routes
        .filter((r) => r.origin === code || r.destination === code)
        .reduce((s, r) => s + r.operated, 0)
      return `<g class="airport" tabindex="0" role="button" aria-label="Inspect ${code}" data-port="${code}" data-tip="${code} · ${n} arriving and departing flights" transform="translate(${a} ${b})">
   <circle r="12" fill="url(#halo)"/><circle r="6.5" fill="#143649" stroke="#59edcc" stroke-opacity=".65"/>
   <circle r="3" fill="#72ffda"/><text x="${dx}" y="${dy + 3}" text-anchor="${dx < 0 ? 'end' : 'start'}">${code}</text></g>`
    })
    let bg = svg.querySelector('#terrain')
    if (!bg) {
      svg.innerHTML = `<defs>
    <pattern id="dots" width="4" height="4" patternUnits="userSpaceOnUse"><circle cx="1" cy="1" r=".75" fill="#52789b" opacity=".55"/></pattern>
    <radialGradient id="halo"><stop stop-color="#52ebc7" stop-opacity=".8"/><stop offset="1" stop-color="#52ebc7" stop-opacity="0"/></radialGradient>
    <path id="land" d="${terrain.land}"/>
    </defs><g id="terrain"><path d="${outline}" stroke="#1d3551" stroke-width=".6" opacity=".55" vector-effect="non-scaling-stroke"/>
    <use href="#land" fill="#213956" stroke="#416488" stroke-width=".13" fill-rule="evenodd"/>
    <use href="#land" fill="url(#dots)" fill-rule="evenodd"/>
    <path d="${terrain.borders}" stroke="#416184" stroke-width=".45" vector-effect="non-scaling-stroke" fill="none"/></g><g id="airways"></g>`
      bg = svg.querySelector('#terrain')
    }
    svg.querySelector('pattern').setAttribute('patternTransform', 'scale(' + 1 / k + ')')
    bg.setAttribute('transform', `translate(${x} ${y}) scale(${k})`)
    svg.querySelector('#airways').innerHTML = lines.reverse().join('') + nodes.join('')
  }
  const observer = new ResizeObserver(render)
  observer.observe(host)
  host.cleanup = () => observer.disconnect()
  host.querySelectorAll('[data-zoom]').forEach(
    (btn) =>
      (btn.onclick = () => {
        const action = btn.dataset.zoom,
          old = zoom
        zoom =
          action === 'scan' ? 1 : Math.min(8, Math.max(0.7, zoom * (action === 'plus' ? 1.35 : 1 / 1.35)))
        pan = action === 'scan' ? [0, 0] : pan.map((v) => (v * zoom) / old)
        render()
      }),
  )
  svg.onpointerdown = (e) => {
    drag = [e.clientX, e.clientY, ...pan]
    if (!e.target.closest('[data-port],[data-route]')) svg.setPointerCapture(e.pointerId)
  }
  svg.onpointermove = (e) => {
    if (drag && svg.hasPointerCapture(e.pointerId)) {
      pan = [drag[2] + e.clientX - drag[0], drag[3] + e.clientY - drag[1]]
      render()
    }
  }
  svg.onlostpointercapture = svg.onpointerup = svg.onpointercancel = () => (drag = null)
  render()
}
