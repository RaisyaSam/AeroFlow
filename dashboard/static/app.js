import { drawMap } from './map.js'
const $ = (s) => document.querySelector(s),
  root = $('#screen')
const pages = {
  overview: [
    'Aviation overview',
    'layout-dashboard',
    'Flight operations and passenger demand across the network.',
  ],
  network: ['Flight network', 'globe', 'Explore operated routes and airport connectivity.'],
  passengers: ['Passenger analytics', 'users', 'Travel frequency, connections and route demand.'],
  quality: ['Data quality', 'shield-check', 'Validation outcomes and quarantine evidence by delivery.'],
  performance: ['Spark performance', 'gauge', 'Compare measured execution plans and task distribution.'],
  incidents: ['Incident simulator', 'triangle-alert', 'Run isolated recovery drills on synthetic data.'],
  lineage: ['Data lineage', 'workflow', 'Trace the selected delivery from raw files to published models.'],
}
const esc = (x) =>
  String(x ?? '').replace(
    /[&<>"']/g,
    (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' })[c],
  )
const ico = (n) => `<svg class="ui" aria-hidden="true"><use href="/icons.svg#${n}"/></svg>`
const num = (x) => (x == null ? '—' : Number(x).toLocaleString('en-US', { maximumFractionDigits: 1 }))
const rate = (n, d) => (!d ? '—' : n > 0 && n / d < 0.001 ? '&lt;0.1%' : num((n / d) * 100) + '%')
const time = (x) =>
  new Date(x).toLocaleString('en-GB', {
    day: 'numeric',
    month: 'short',
    year: 'numeric',
    hour: '2-digit',
    minute: '2-digit',
    timeZone: 'UTC',
  }) + ' UTC'
const total = (list, k) => list.reduce((s, r) => s + Number(r[k] || 0), 0)
const label = (m) =>
  new Date(m + '-01T00:00:00Z').toLocaleDateString('en-US', {
    month: 'short',
    year: 'numeric',
    timeZone: 'UTC',
  })
const colors = ['var(--blue)', 'var(--mint)', 'var(--purple)', 'var(--amber)']
const badge = (icon, color) => `<span class="badge" style="--accent:${color}">${ico(icon)}</span>`
const status = (text, ok = true) => `<span class="pill ${ok ? '' : 'warn'}"><i></i>${esc(text)}</span>`
const btn = (id, text, icon, primary = false, disabled = false) =>
  `<button id="${id}" class="${primary ? 'primary' : 'soft'}" ${disabled ? 'disabled' : ''}>${ico(icon)}${esc(text)}</button>`
const select = (id, title, choices, value, icon) =>
  `<label class="select ${icon ? '' : 'mini'}">${icon ? ico(icon) : ''}<select id="${id}" aria-label="${title}">${choices.map(([k, t]) => `<option value="${esc(k)}" ${k === value ? 'selected' : ''}>${esc(t)}</option>`).join('')}</select>${ico('chevron-down')}</label>`
const link = (id, text) => `<a class="link" href="#${id}">${text}${ico('arrow-up-right')}</a>`
const panel = (title, body, control = '', extra = '') =>
  `<section class="card ${extra}"><div class="cardhead"><h2>${title}</h2>${control}</div>${body}</section>`
const grid = (a, b, equal = false) => `<div class="grid ${equal ? 'two' : ''}">${a}${b}</div>`
const note = (text) => `<div class="note">${ico('info')}<span>${text}</span></div>`
const empty = (text) => `<p class="empty">${esc(text)}</p>`
const track = (n, d, color = 'var(--blue)') =>
  `<span class="track"><span style="width:${d ? (100 * n) / d : 0}%;background:${color}"></span></span>`
const table = (headers, records) =>
  `<div class="tablewrap"><table><thead><tr>${headers.map((t) => '<th>' + t + '</th>').join('')}</tr></thead><tbody>${records.map((cols) => '<tr>' + cols.map((t) => '<td>' + t + '</td>').join('') + '</tr>').join('')}</tbody></table></div>`
const list = (items) =>
  `<div class="performance">${items.map(([name, value, icon]) => `<div class="row">${icon ? ico(icon) : ''}<span>${name}</span><div class="spacer"></div><b>${value}</b></div>`).join('')}</div>`
let msgTimer,
  poll,
  version = 0,
  catalog,
  ops,
  page,
  selected = '',
  qualityId = '',
  month = '',
  origin = '',
  destination = '',
  volume = 'passengers',
  graph = 'passengers',
  variant = 'merge',
  report = '',
  scenario = 'records',
  layer = 'gold'
const notice = (text) => {
  clearTimeout(msgTimer)
  $('#notice').textContent = text
  msgTimer = setTimeout(() => ($('#notice').textContent = ''), 3800)
}
async function request(url, opts) {
  const r = await fetch(url, opts)
  const body = await r.json()
  if (!r.ok) throw new Error(body.error || 'Unable to read outputs')
  return body
}
function modal(title, html) {
  $('#detail').innerHTML =
    `<div class="cardhead"><h2>${esc(title)}</h2><button class="icon" aria-label="Close">${ico('x')}</button></div><div class="pad">${html}</div>`
  $('#detail button').onclick = () => $('dialog').close()
  $('dialog').showModal()
}
function heading(controls = '') {
  const [name, , subtitle] = pages[page]
  const title = page === 'performance' ? 'Spark performance lab' : name
  return `<div class="heading"><div><h1>${title}</h1><p>${subtitle}</p></div><div class="actions">${controls}</div></div>`
}
function smooth(points) {
  return points
    .map(([x, y], i) => {
      if (!i) return 'M' + x + ' ' + y
      const [a, b] = points[i - 1],
        m = (x + a) / 2
      return `C${m} ${b} ${m} ${y} ${x} ${y}`
    })
    .join(' ')
}
function spark(values, i) {
  if (values.length < 2) return ''
  const c = colors[i],
    top = Math.max(1, ...values),
    line = smooth(values.map((n, j) => [(j * 100) / (values.length - 1), 39 - (35 * n) / top]))
  return `<svg class="spark" viewBox="0 0 100 44" preserveAspectRatio="none" aria-hidden="true"><defs><linearGradient id="g${i}" x1="0" x2="0" y1="0" y2="1"><stop stop-color="${c}" stop-opacity=".26"/><stop offset="1" stop-color="${c}" stop-opacity="0"/></linearGradient></defs><path d="${line}L100 44H0Z" fill="url(#g${i})"/><path d="${line}" stroke="${c}" stroke-width="1.8" fill="none" vector-effect="non-scaling-stroke"/></svg>`
}
function metrics(cards) {
  return (
    '<div class="grid metrics">' +
    cards
      .map(
        ([name, value, caption, icon, points], i) =>
          `<div class="card metric"><div class="label">${badge(icon, colors[i])}${name}</div><strong>${value}</strong><small>${caption}</small>${points && !month ? spark(points, i) : ''}</div>`,
      )
      .join('') +
    '</div>'
  )
}
function chart(data, key, color) {
  const holder = $('#plot')
  const paint = () => {
    if (!holder.isConnected || holder.clientWidth <= 48 || !data.length) return
    const w = holder.clientWidth,
      h = 206,
      l = 40,
      r = 8,
      b = 28,
      scale = (w - l - r) / data.length
    const raw = Math.max(1, ...data.map((x) => x[key])) / 4,
      unit = 10 ** Math.floor(Math.log10(raw)),
      step = Math.ceil(raw / unit) * unit,
      top = 4 * step
    const y = (n) => h - b - ((h - b - 15) * n) / top
    const points = data.map((d, i) => [l + scale * (i + 0.5), y(d[key])])
    const path = smooth(points)
    holder.setAttribute('viewBox', `0 0 ${w} ${h}`)
    holder.innerHTML =
      `<defs><linearGradient id="area" x1="0" x2="0" y1="0" y2="1"><stop stop-color="${color}" stop-opacity=".32"/><stop offset="1" stop-color="${color}" stop-opacity=".015"/></linearGradient></defs>` +
      Array.from(
        { length: 5 },
        (_, i) =>
          `<path stroke="#293950" stroke-dasharray="3 4" d="M${l} ${y(i * step)} H${w - r}"/><text x="${l - 8}" y="${y(i * step) + 4}" text-anchor="end">${num(i * step)}</text>`,
      ).join('') +
      `<path d="${path} V${h - b} H${points[0][0]} Z" fill="url(#area)"/><path d="${path}" stroke="${color}" stroke-width="2.5" fill="none"/>` +
      points
        .map(
          ([x, z], i) =>
            `<g data-month="${data[i].period}" data-tip="${label(data[i].period)} · ${num(data[i][key])} ${key}"><rect x="${x - scale / 2}" width="${scale}" height="${h - b}" fill="${data[i].period === month ? '#25365988' : 'transparent'}"/><circle cx="${x}" cy="${z}" r="3.5" fill="${color}" stroke="#111c30" stroke-width="1.5"/><text x="${x}" y="${h - 5}" text-anchor="middle">${scale < 29 && i % 2 ? '' : label(data[i].period).slice(0, 3)}</text></g>`,
        )
        .join('')
  }
  const observer = new ResizeObserver(paint)
  observer.observe(holder)
  holder.cleanup = () => observer.disconnect()
}
const plot =
  '<div class="chartbox"><svg class="chart" id="plot" role="img" aria-label="Monthly trend"></svg></div>'
function ranks(routes, limit = 6) {
  const sorted = [...routes].sort((a, b) => b[volume] - a[volume]).slice(0, limit)
  return (
    '<div class="ranks">' +
    sorted
      .map(
        (r, i) =>
          `<button class="rank" data-route="${r.origin}-${r.destination}"><span class="row">${r.origin}${ico('arrow-right')}${r.destination}<span class="spacer"></span>${num(r[volume])}</span>${track(r[volume], sorted[0][volume], volume === 'passengers' ? '#72aaff' : '#52ceaf')}</button>`,
      )
      .join('') +
    '</div>'
  )
}
const rankControl = () =>
  select(
    'volume',
    'Rank by',
    [
      ['passengers', 'Passengers'],
      ['operated', 'Flights'],
    ],
    volume,
  )
function filters(includeDate = true) {
  const ready = catalog.batches.filter((b) => b.status === 'READY')
  return (
    select(
      'delivery',
      'Gold batch',
      ready.map((b) => [b.id, 'Seed ' + b.delivery.split('-')[2] + ' · ' + b.id.slice(0, 5)]),
      selected,
      'database',
    ) +
    (includeDate
      ? select(
          'month',
          'Service month',
          [['', 'All months'], ...ops.trend.map((t) => [t.period, label(t.period)])],
          month,
          'calendar-days',
        )
      : '')
  )
}
function summary(s) {
  return list([
    [
      'Active airports',
      new Set(ops.routes.filter((r) => r.operated).flatMap((r) => [r.origin, r.destination])).size,
      'map-pin',
    ],
    ['Avg. departure delay', s.delay == null ? '—' : num(s.delay) + ' min', 'timer'],
    ['Cancelled flights', num(s.cancelled), 'circle-alert'],
    ['Cancellation rate', rate(s.cancelled, s.scheduled), 'chart-pie'],
  ])
}
function overview() {
  const s = ops.totals,
    routes = ops.routes.filter((r) => r.operated),
    trend = ops.trend
  const cards = metrics([
    [
      'Scheduled flights',
      num(s.scheduled),
      'All departures',
      'calendar-days',
      trend.map((t) => t.scheduled),
    ],
    [
      'Operated flights',
      num(s.operated),
      rate(s.operated, s.scheduled) + ' completed',
      'plane-takeoff',
      trend.map((t) => t.operated),
    ],
    ['Passengers', num(ops.journey.boardings), 'Total boardings', 'users', trend.map((t) => t.passengers)],
    [
      'On-time rate',
      rate(s.punctual, s.operated),
      'Under 15 min',
      'clock-3',
      trend.map((t) => (t.operated ? (100 * t.punctual) / t.operated : 0)),
    ],
  ])
  const network = panel(
    'Flight network',
    '<div class="map"></div>',
    link('network', 'Explore map'),
    'mapcard',
  )
  const top = panel('Top routes', ranks(routes), rankControl())
  root.innerHTML =
    heading(filters()) +
    cards +
    grid(network, top) +
    grid(
      panel(
        'Monthly activity',
        plot,
        select(
          'graph',
          'Trend metric',
          [
            ['passengers', 'Passengers'],
            ['scheduled', 'Scheduled flights'],
            ['operated', 'Operated flights'],
          ],
          graph,
        ),
      ),
      panel('Operations summary', summary(s)),
    )
  chart(trend, graph, graph === 'passengers' ? colors[0] : colors[1])
  return drawMap($('.map'), routes, false, ico)
}
function network() {
  const ports = ops.ports.map((p) => [p.code, p.code + ' · ' + p.city])
  const routes = ops.routes.filter(
    (r) =>
      r.operated && (!origin || origin === r.origin) && (!destination || destination === r.destination),
  )
  const controls =
    '<div class="actions">' +
    select('origin', 'Origin', [['', 'All origins'], ...ports], origin, 'plane-takeoff') +
    select(
      'destination',
      'Destination',
      [['', 'All destinations'], ...ports],
      destination,
      'plane-landing',
    ) +
    btn('reset', 'Reset', 'rotate-ccw') +
    '</div>'
  const footer = `<div class="mapfoot"><span><b>${routes.length}</b> routes</span><span><b>${total(routes, 'operated')}</b> flights</span><span><b>${num(total(routes, 'passengers'))}</b> boardings</span><div class="spacer"></div>Select an airport or flight path</div>`
  const all = table(
    ['Origin', 'Destination', 'Flights', 'Boardings', 'Avg. delay'],
    routes.map((r) => [
      `<button class="link" data-route="${r.origin}-${r.destination}">${r.origin} ${ico('arrow-up-right')}</button>`,
      r.destination,
      r.operated,
      num(r.passengers),
      num(r.delay) + ' min',
    ]),
  )
  const conn = ops.ports
    .map((p) => [p.code, routes.filter((r) => r.origin === p.code || r.destination === p.code)])
    .filter((x) => x[1].length)
    .map(([code, rs]) => [
      code,
      new Set(rs.flatMap((r) => [r.origin, r.destination]).filter((k) => k !== code)).size,
      total(rs, 'operated'),
    ])
    .sort((a, b) => b[2] - a[2])
  root.innerHTML =
    heading(filters()) +
    panel('Route explorer', '<div class="map big"></div>' + footer, controls) +
    '<br>' +
    grid(
      panel('Operated routes', all),
      panel('Connectivity', table(['Airport', 'Neighbours', 'Flights'], conn)),
    )
  return drawMap($('.map'), routes, true, ico)
}
function passengers() {
  const j = ops.journey
  const cards = metrics([
    ['Boardings', num(j.boardings), 'Journey events', 'plane'],
    ['Travellers', num(j.people), 'Distinct passengers', 'users'],
    [
      'Legs per traveller',
      j.people ? (j.boardings / j.people).toFixed(2) : '—',
      'Selected period',
      'route',
    ],
    ['Connections', num(j.transfers), rate(j.transfers, j.boardings) + ' of boardings', 'git-fork'],
  ])
  const bars = (rows, key, val) =>
    '<div class="ranks">' +
    rows
      .map(
        (r) =>
          `<div class="rank"><div class="row">${r[key]}<div class="spacer"></div>${num(r[val])} <small>${val}</small></div>${track(r[val], total(rows, val), colors[2])}</div>`,
      )
      .join('') +
    '</div>'
  root.innerHTML =
    heading(filters()) +
    cards +
    grid(
      panel('Monthly connecting boardings', plot),
      panel(
        'Travel frequency',
        bars(
          ops.frequency.map((r) => ({ ...r, caption: r.legs + (r.legs === 1 ? ' flight' : ' flights') })),
          'caption',
          'people',
        ) +
          '<div class="rule"><h3>Connection airports</h3></div>' +
          (j.transfers
            ? bars(ops.transfers, 'origin', 'transfers')
            : empty('No connections in this period')),
      ),
    ) +
    grid(
      panel(
        'Multi-flight itineraries',
        ops.paths.length
          ? table(
              ['Legs in chronological order', 'Travellers'],
              ops.paths.map((r) => [esc(r.itinerary), r.people]),
            )
          : empty('No repeat travellers in this period'),
      ),
      panel('Route demand', ranks(ops.routes.filter((r) => r.operated)), rankControl()),
    )
  chart(ops.connections, 'transfers', colors[2])
}
let evidence = []
function exceptions(q) {
  evidence = q.rejects
  return q.rejects.length
    ? table(
        ['Evidence', 'Rejected', 'Rule', 'Source'],
        q.rejects.map((r, i) => [
          `<button class="link" data-evidence="${i}">Inspect ${ico('arrow-up-right')}</button>`,
          num(r.n),
          esc(r.rule),
          esc(r.sourceTable),
        ]),
      )
    : empty('No quarantined rows in this batch.')
}
const approval = (q) => status(q.status, q.status === 'READY')
function quality(q) {
  const invalid = total(q.counts, 'rejected'),
    dupes = total(
      q.rejects.filter((x) => x.rule === 'DUPLICATE'),
      'n',
    )
  const orphan = total(
    q.rejects.filter((x) => /ORPHAN|REFERENCE|UNKNOWN_AIRLINE|INVALID_BOOKING/.test(x.rule)),
    'n',
  )
  const age = Math.max(0, (Date.now() - Date.parse(q.ingested)) / 3600000)
  const history = [...catalog.batches].sort((a, b) => b.ingested.localeCompare(a.ingested))
  root.innerHTML =
    heading(
      select(
        'qualityId',
        'Validation batch',
        history.map((b) => [b.id, b.delivery.split('-')[2] + ' · ' + b.status + ' · ' + b.id.slice(0, 7)]),
        q.id,
        'database',
      ),
    ) +
    metrics([
      [
        'Rejected rows',
        num(invalid),
        rate(invalid, total(q.counts, 'inputRows')) + ' of all inputs',
        'shield-check',
      ],
      ['Duplicates', num(dupes), 'Discarded copies', 'layers'],
      ['Broken links', num(orphan), 'Reference errors', 'git-branch'],
      ['Ingestion age', age > 48 ? num(age / 24) + ' d' : num(age) + ' h', 'Since Bronze write', 'clock-3'],
    ]) +
    grid(
      panel('Quarantine', exceptions(q), approval(q)),
      panel(
        'Batch integrity',
        list([
          ['Input records', num(total(q.counts, 'inputRows'))],
          ['Accepted', num(total(q.counts, 'accepted'))],
          ['Late events', num(total(q.counts, 'lateRows'))],
          ['Source tables', q.counts.length],
        ]),
      ),
    ) +
    grid(
      panel(
        'Validation by source',
        table(
          ['Source', 'Read', 'Accepted', 'Rejected'],
          q.counts.map((c) => [esc(c.sourceTable), num(c.inputRows), num(c.accepted), num(c.rejected)]),
        ),
      ),
      panel(
        'Validation history',
        table(
          ['Batch', 'Gate', 'Ingested'],
          history.map((b) => [
            `<button class="link" data-batch="${b.id}">${b.id.slice(0, 8)}</button>`,
            approval(b),
            time(b.ingested),
          ]),
        ),
      ),
    )
}
function performance(reports) {
  if (!reports.length) {
    root.innerHTML =
      heading() + note('No completed reports yet. Run <code>make benchmark</code> and refresh.')
    return
  }
  const r = reports.find((r) => r.run === report) || reports[0]
  report = r.run
  const x = r.variants.find((v) => v.variant === variant) || r.variants[0]
  const bytes = (n) =>
    Number(n) >= 1048576
      ? (n / 1048576).toFixed(2) + ' MB'
      : Number(n) >= 1024
        ? (n / 1024).toFixed(1) + ' KB'
        : n + ' B'
  const latency = (v) =>
    num(v.us / 1000) +
    ' ms' +
    track(
      +v.us,
      Math.max(...r.variants.filter((b) => b.family === v.family).map((b) => +b.us)),
      v === x ? colors[1] : colors[0],
    )
  const variants = {
    merge: 'Sort-merge',
    adaptive: 'Adaptive join',
    salt: 'Key salting',
    preaggregate: 'Pre-aggregate',
    broadcast: 'Broadcast',
    flat: 'Flat scan',
    pruned: 'Pruned scan',
    expanded: 'Full window',
    grouped: 'Group first',
    csv: 'CSV',
    parquet: 'Parquet',
    full: 'Full refresh',
    incremental: 'Incremental',
  }
  const airports = Object.entries(r.profile).filter(([k]) => k !== 'late'),
    n = airports.reduce((s, [, v]) => s + Number(v), 0)
  const max = Math.max(...x.partitions.map((t) => +t.shuffleRows))
  const bars = x.partitions
    .map(
      (t) =>
        `<div class="rank"><div class="row">Partition ${t.partition}<div class="spacer"></div>${num(t.shuffleRows)} <small>rows · ${t.ms} ms</small></div>${track(+t.shuffleRows, max, +t.shuffleRows === max ? colors[3] : colors[0])}</div>`,
    )
    .join('')
  const desc = (rep) =>
    (rep.environment[2].includes('spark://') ? 'Cluster' : 'Local') +
    ' · ' +
    rep.environment[0].split('-')[1] +
    ' · ' +
    rep.run.slice(-6)
  root.innerHTML =
    heading(
      select(
        'report',
        'Benchmark report',
        reports.map((r) => [r.run, desc(r)]),
        report,
        'database',
      ) +
        select(
          'variant',
          'Execution variant',
          r.variants.map((v) => [v.variant, variants[v.variant]]),
          x.variant,
          'gauge',
        ),
    ) +
    metrics([
      ['Median time', num(x.us / 1000) + ' ms', x.samples.length + ' measured runs', 'timer'],
      ['Shuffle read', bytes(x.shuffleRead), num(x.tasks) + ' tasks', 'arrow-down'],
      ['Shuffle write', bytes(x.shuffleWrite), bytes(x.diskSpill) + ' disk spill', 'arrow-up'],
      ['Longest task', num(x.maxTaskMs) + ' ms', 'Median run', 'clock-3'],
    ]) +
    grid(
      panel(
        'Benchmark comparisons',
        table(
          ['Workload', 'Strategy', 'Median', 'Tasks'],
          r.variants.map((v) => [
            v.family,
            `<button data-variant="${v.variant}" class="link" style="color:${x === v ? 'var(--mint)' : 'var(--blue)'}">${variants[v.variant]}${x === v ? ' ✓' : ''}</button>`,
            latency(v),
            v.tasks,
          ]),
        ),
        '<small>Bars relative to workload</small>',
        'bench',
      ),
      panel(
        'Shuffle distribution',
        '<div class="pad"><p>Stage ' +
          x.partitions[0].stage +
          ' · most records read by a single task</p></div><div class="ranks">' +
          bars +
          '</div>',
      ),
    ) +
    grid(
      panel(
        'Origin skew',
        '<div class="ranks">' +
          airports
            .map(
              ([code, count]) =>
                `<div class="rank"><div class="row">${code}<span class="spacer"></span>${num(count)} · ${rate(count, n)}</div>${track(+count, n, colors[2])}</div>`,
            )
            .join('') +
          '</div>',
      ),
      panel(
        'Run details',
        '<div class="pad"><code>' +
          esc(r.environment.join('\n')) +
          '</code><p>Measured durations · ' +
          x.samples.map((t) => num(t / 1000) + ' ms').join(', ') +
          '</p></div>',
      ),
    ) +
    note(
      'Timings exclude warm-ups. Task counters are from the median run. Benchmarks use a separate skewed delivery.',
    )
}
const drills = {
  records: [
    'Malformed records',
    'Conflicting status, invalid schedules and boarding errors cascade to related records.',
    'Review the quarantine, then restore the original export.',
  ],
  missing: [
    'Missing bookings',
    'The incoming delivery is missing its bookings folder.',
    'Restore the complete delivery before retrying Bronze.',
  ],
  empty: [
    'Empty bookings',
    'A valid bookings file arrives without any rows.',
    'Replace the empty file with the complete export.',
  ],
  volume: [
    'Volume drop',
    'A partial bookings file agrees with its manifest but misses the independent baseline.',
    'Restore the full bookings export.',
  ],
  schema: [
    'Schema drift',
    'The aircraft feed loses its seat count column.',
    'Restore the contracted aircraft schema.',
  ],
  late: [
    'Late arrivals',
    'A strict 1% threshold holds valid late boardings.',
    'Re-evaluate in an isolated review directory using the default policy.',
  ],
  interrupt: [
    'Interrupted publication',
    'A controlled failure occurs after staging and before publication.',
    'Replay the verified input and rebuild the unpublished stage.',
  ],
}
let drillRun = ''
function incidents(d) {
  const [title, impact, repair] = drills[scenario]
  const held = d.batches?.find((b) => b.status === 'HELD'),
    ready = d.batches?.find((b) => b.status === 'READY')
  const failed = d.history?.find((row) => row.status === 'FAILED')
  const working = d.job?.status === 'running'
  const msg = working
    ? 'Spark is running ' + d.job.action + '…'
    : d.busy
      ? 'Spark is busy with another local job. Controls will unlock automatically.'
      : d.job?.status === 'failed'
        ? 'Command failed. Inspect ' + esc(d.job.log)
        : 'Each simulation writes a separate local test delivery. The primary lake is unchanged.'
  drillRun = d.run || ''
  const impactList = (q) =>
    list([
      ['Rejected records', num(total(q.counts, 'rejected'))],
      ['Late events', num(total(q.counts, 'lateRows'))],
      [
        'Accepted boardings',
        num(q.counts.find((t) => t.sourceTable === 'passenger_flight_events')?.accepted),
      ],
      ['Gold published', q.status === 'READY' ? 'Yes' : 'No'],
    ])
  const before = held
    ? impactList(held)
    : failed
      ? '<div class="pad"><pre>' +
        esc(failed.detail) +
        '</pre><p>Processing stopped before publication.</p></div>'
      : empty('Start a simulation to capture evidence.')
  root.innerHTML =
    heading(
      select(
        'scenario',
        'Incident type',
        Object.entries(drills).map(([id, row]) => [id, row[0]]),
        scenario,
        'triangle-alert',
      ),
    ) +
    note(msg) +
    panel(
      title,
      `<div class="pad"><p>${impact} ${repair}</p><br><div class="actions">${btn('simulate', 'Run simulation', 'play', true, !!d.busy)}${btn('recover', 'Replay corrected batch', 'rotate-ccw', false, !d.run || !!d.busy)}</div></div>`,
      status('Synthetic drill', false),
    ) +
    '<br>' +
    grid(
      panel('Before recovery', before, held ? approval(held) : failed ? status('FAILED', false) : ''),
      panel(
        'After recovery',
        ready ? impactList(ready) : empty(working ? 'Waiting for Spark…' : 'No corrected delivery yet.'),
        ready ? approval(ready) : '',
      ),
      true,
    ) +
    (held
      ? panel(
          'Investigation',
          exceptions(held) + '<div class="rule"><code>' + esc(held.checks) + '</code></div>',
        ) + '<br>'
      : '') +
    (d.history
      ? panel(
          'Attempt history',
          table(
            ['UTC time', 'State', 'Policy'],
            d.history.map((h) => [
              time(h.when),
              status(h.status, ['START', 'INGESTED', 'READY'].includes(h.status)),
              esc(h.policy),
            ]),
          ),
          esc(d.run),
        )
      : '')
  if (d.busy) poll = setTimeout(() => refresh(false), 4000)
}
const dependencies = {
  fact_flight_operations: 'flight_occurrences, flight_schedules, aircraft → airport and route metrics',
  fact_passenger_journeys:
    'passenger_flight_events, bookings, passenger_profiles, flight_occurrences → passenger analytics and Iceberg',
  fact_flight_delays: 'flight_delays, flight_occurrences → delay analysis',
  agg_route_performance: 'flight_occurrences → route comparisons',
  agg_daily_airport_performance: 'flight_occurrences → daily departure totals',
  agg_monthly_passenger_demand: 'passenger_flight_events → monthly boardings',
  agg_data_quality_metrics: 'all feeds and quarantine → publication checks',
  dim_airport: 'airports → network labels',
  dim_airline: 'airlines → carrier lookup',
  dim_date: 'flight_occurrences → service calendar',
  dim_route: 'flight_occurrences → directional routes',
  dim_aircraft: 'aircraft → capacity checks',
  dim_passenger: 'passenger_profiles → versioned passenger keys',
}
function lineage(d) {
  const stages = [
    ['bronze', 'Bronze', d.sources.length + ' source files', 'database'],
    ['silver', 'Silver', d.counts.length + ' validated feeds', 'shield-check'],
    ['gold', 'Gold', Object.keys(d.models).length + ' models', 'layers'],
    ['outputs', 'Consumers', 'Downstream dependencies', 'workflow'],
  ]
  const items = stages
    .map(
      ([id, name, desc, icon], i) =>
        `<button data-layer="${id}" class="card ${layer === id ? 'current' : ''}">${badge(icon, colors[i])}<b>${name}</b><small>${desc}</small></button>`,
    )
    .join(ico('arrow-right'))
  const detail = {
    bronze: table(
      ['Raw file', 'Rows', 'SHA-256'],
      d.sources.map((r) => [esc(r.file), num(r.rows), esc(r.hash)]),
    ),
    silver: table(
      ['Source', 'Input', 'Accepted', 'Rejected', 'Late'],
      d.counts.map((r) => [
        esc(r.sourceTable),
        num(r.inputRows),
        num(r.accepted),
        num(r.rejected),
        num(r.lateRows),
      ]),
    ),
    gold: table(
      ['Gold model', 'Rows', 'Inputs and consumers'],
      Object.entries(d.models).map(([name, n]) => [name, num(n), esc(dependencies[name])]),
    ),
    outputs: table(
      ['Feed', 'Consumer'],
      [
        ['Gold flight and journey facts', 'Overview, network and passenger views'],
        ['Silver operations, bookings, passengers', 'Spark journey, volume, ranking and co-travel reports'],
        ['READY Gold journey events', 'Iceberg merge and interval checks'],
        ['Quality and quarantine', 'Data quality and investigation views'],
        ['Spark listener reports', 'Performance lab'],
      ],
    ),
  }
  root.innerHTML =
    heading(filters(false)) +
    '<div class="flow">' +
    items +
    '</div>' +
    panel(stages.find((s) => s[0] === layer)[1] + ' · ' + esc(d.delivery), detail[layer], approval(d)) +
    '<br>' +
    note('Immutable batch <code>' + d.id + '</code>')
}
function inspectRoute(key) {
  const r = ops.routes.find((v) => v.origin + '-' + v.destination === key)
  if (!r) return
  const city = (code) => ops.ports.find((p) => p.code === code).city
  modal(
    city(r.origin) + ' → ' + city(r.destination),
    list([
      ['Route', key],
      ['Scheduled', r.scheduled],
      ['Operated', r.operated],
      ['Passengers', num(r.passengers)],
      ['Average delay', num(r.delay) + ' min'],
      ['On-time departures', rate(r.punctual, r.operated)],
    ]) + `<button class="soft" data-focus="${key}">Show route on map ${ico('arrow-up-right')}</button>`,
  )
}
function inspectPort(code) {
  const p = ops.ports.find((t) => t.code === code)
  const connected = ops.routes.filter((r) => r.operated && (r.origin === code || r.destination === code))
  modal(
    p.city + ' · ' + code,
    '<small>All operated routes in this period</small>' +
      list([
        [
          'Outbound flights',
          total(
            connected.filter((r) => r.origin === code),
            'operated',
          ),
        ],
        [
          'Inbound flights',
          total(
            connected.filter((r) => r.destination === code),
            'operated',
          ),
        ],
        [
          'Neighbours',
          [...new Set(connected.flatMap((r) => [r.origin, r.destination]).filter((s) => s !== code))].join(
            ', ',
          ),
        ],
      ]) +
      (connected.some((r) => r.origin === code)
        ? `<button class="soft" data-focus="${code}-">Show departures ${ico('arrow-up-right')}</button>`
        : `<button class="soft" data-focus="-${code}">Show arrivals ${ico('arrow-up-right')}</button>`),
  )
}
function clean() {
  clearTimeout(poll)
  document.querySelectorAll('.map,.chart').forEach((el) => el.cleanup?.())
  $('#tip')?.remove()
}
async function refresh(reload = true) {
  clean()
  const seq = ++version
  page = Object.hasOwn(pages, location.hash.slice(1)) ? location.hash.slice(1) : 'overview'
  const title = pages[page][0]
  document.title = 'AeroFlow · ' + title
  $('nav').innerHTML = Object.entries(pages)
    .map(
      ([id, [name, icon]], i) =>
        (i === 0 ? '<small>Operations</small>' : i === 3 ? '<small>Engineering</small>' : '') +
        `<a href="#${id}" ${page === id ? 'class="active" aria-current="page"' : ''}>${ico(icon)}${name}</a>`,
    )
    .join('')
  $('#breadcrumb').innerHTML = ico('chevron-right') + title
  $('#reload').classList.add('spin')
  try {
    if (reload || !catalog) {
      const data = await request('/api/catalog')
      if (seq !== version) return
      catalog = data
    }
    const ready = catalog.batches.filter((b) => b.status === 'READY')
    if (!ready.find((b) => b.id === selected)) selected = ready[0]?.id
    if (!catalog.batches.some((b) => b.id === qualityId))
      qualityId = catalog.batches.find((b) => b.status === 'HELD')?.id || selected
    const g = ready.find((b) => b.id === selected)
    $('#source').innerHTML =
      '<b>' +
      ico('database') +
      'Local warehouse</b><small>' +
      (g ? 'Gold · ' + g.id.slice(0, 9) + '<br>Seed ' + g.delivery.split('-')[2] : 'No READY batch') +
      '</small>'
    const targets = {
      performance: '/api/performance',
      quality: '/api/quality?id=' + qualityId,
      incidents: '/api/incident?name=' + scenario,
      lineage: '/api/lineage?id=' + selected,
    }
    if (!g && !(page === 'quality' && qualityId) && !['incidents', 'performance'].includes(page)) {
      root.innerHTML =
        heading() + note('No READY batch. Run <code>make pipeline</code> in AeroFlow, then refresh.')
      return
    }
    const data = await request(targets[page] || '/api/operations?id=' + selected + '&month=' + month)
    if (seq !== version) return
    clean()
    if (targets[page]) {
      ;({ quality, performance, incidents, lineage })[page](data)
    } else {
      ops = data
      await { overview, passengers, network }[page]()
    }
    if (seq !== version) return
    const footer = document.createElement('footer')
    footer.textContent = ['overview', 'passengers', 'network', 'lineage'].includes(page)
      ? 'Synthetic aviation data  /  ' + g.delivery + '  /  Ingested ' + time(g.ingested)
      : 'AeroFlow  /  Local synthetic data'
    root.append(footer)
  } catch (e) {
    if (seq === version) root.innerHTML = heading() + empty(e.message)
  } finally {
    if (seq === version) $('#reload').classList.remove('spin')
  }
}
document.addEventListener('change', (e) => {
  const v = e.target.value
  switch (e.target.id) {
    case 'delivery':
      selected = v
      month = ''
      origin = destination = ''
      break
    case 'month':
      month = v
      break
    case 'origin':
      origin = v
      break
    case 'destination':
      destination = v
      break
    case 'volume':
      volume = v
      break
    case 'graph':
      graph = v
      break
    case 'qualityId':
      qualityId = v
      break
    case 'variant':
      variant = v
      break
    case 'report':
      report = v
      break
    case 'scenario':
      scenario = v
      break
    default:
      return
  }
  refresh(false)
})
document.addEventListener('click', async (e) => {
  const el = e.target.closest('button,[data-month],[data-route],[data-port]')
  if (!el) return
  const d = el.dataset
  if (d.route) return inspectRoute(d.route)
  if (d.port) return inspectPort(d.port)
  if (d.focus) {
    $('dialog').close()
    ;[origin, destination] = d.focus.split('-')
    if (page !== 'network') {
      location.hash = 'network'
      return
    }
  } else if (d.evidence) {
    const r = evidence[+d.evidence]
    modal(
      r.rule,
      '<p>One original synthetic record from ' +
        esc(r.sourceTable) +
        '</p><code>' +
        esc(r.sourceFile) +
        '</code><pre>' +
        esc(JSON.stringify(JSON.parse(r.example), null, 2)) +
        '</pre>',
    )
    return
  } else if (d.batch) qualityId = d.batch
  else if (d.layer) layer = d.layer
  else if (d.variant) variant = d.variant
  else if (d.month) month = month === d.month ? '' : d.month
  else if (el.id === 'reset') origin = destination = ''
  else if (el.id === 'simulate' || el.id === 'recover') {
    el.disabled = true
    try {
      await request('/api/incident', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', 'X-AeroFlow': catalog.token },
        body: JSON.stringify({ action: el.id, name: scenario, run: drillRun }),
      })
    } catch (error) {
      notice(error.message)
    }
  } else return
  refresh(false)
})
document.addEventListener('keydown', (e) => {
  if (e.key === 'Enter' && e.target.dataset.port) inspectPort(e.target.dataset.port)
  if (e.key === 'Escape') document.body.classList.remove('open')
})
document.addEventListener('pointermove', (e) => {
  const tip = e.target.closest('[data-tip]')?.dataset.tip
  if (!tip || e.buttons) {
    $('#tip')?.remove()
    return
  }
  let box = $('#tip')
  if (!box) {
    box = document.createElement('div')
    box.id = 'tip'
    document.body.append(box)
  }
  box.textContent = tip
  box.style.left = Math.max(5, Math.min(e.clientX + 10, innerWidth - box.offsetWidth - 10)) + 'px'
  box.style.top = Math.min(innerHeight - box.offsetHeight - 5, e.clientY + 17) + 'px'
})
$('#menu').innerHTML = ico('panel-left')
$('#menu').onclick = () => document.body.classList.toggle(innerWidth <= 1080 ? 'open' : 'compact')
$('#reload').innerHTML = ico('refresh-cw')
$('#reload').onclick = () => refresh()
$('#veil').onclick = $('aside').onclick = () => document.body.classList.remove('open')
window.onhashchange = () => {
  window.scrollTo(0, 0)
  refresh()
}
refresh()
