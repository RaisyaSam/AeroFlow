// Render a repository card from the bundled map, fonts and eight KUL links.
const { chromium } = require('../../var/ui-tools/node_modules/playwright-core')
const fs = require('node:fs')
const read = (name) => fs.readFileSync('dashboard/static/' + name)
const { land, borders } = JSON.parse(read('atlas.json'))
const ports = JSON.parse(read('airports.json'))
const project = ([lon, lat]) => [855 + 6.1 * (lon - 101.71), 335 - 6.1 * (lat - 2.75)]
const shape = (lines) =>
  lines.map((line) => 'M' + line.map((pt) => project(pt).join(',')).join('L')).join('')
const font = (name, file) =>
  `@font-face{font-family:${name};src:url(data:font/woff2;base64,${read(file + '.woff2').toString('base64')});font-weight:100 900}`
const labels = {
  KUL: [-70, 22],
  ICN: [-48, -17],
  HND: [20, 6],
  SYD: [-62, 3],

  CGK: [-32, 42],
  BKK: [-57, -5],
}
const routes = Object.entries(ports)
  .filter(([code]) => code !== 'KUL')
  .map(([code, pt], i) => {
    const [x, y] = project(pt),
      cx = (x + 855) / 2 + (y - 335) * 0.33,
      cy = (y + 335) / 2 - Math.abs(x - 855) * 0.46
    return `<path d="M855 335Q${cx} ${cy} ${x} ${y}" fill="none" stroke="${i % 2 ? '#b5a0ff' : '#66bbff'}" stroke-width="2.4"/>`
  })
  .join('')
const nodes = Object.entries(ports)
  .map(([code, pt]) => {
    const [x, y] = project(pt),
      r = code === 'KUL' ? 11 : 6,
      label = labels[code]
    return `<g transform="translate(${x} ${y})"><circle r="${r * 2.3}" fill="#54f1c4" fill-opacity=".22"/><circle r="${r}" fill="#081427" stroke="#75f7d5" stroke-width="3"/>${label ? `<text x="${label[0]}" y="${label[1]}" fill="#e7f7ff" stroke="#0e2039" stroke-width="4" paint-order="stroke">${code}</text>` : ''}</g>`
  })
  .join('')
const html = `<!doctype html><meta charset="utf-8"><style>
${font('Inter', 'inter')}${font('Jakarta', 'plus-jakarta-sans')}
body{margin:0;background:#081121;color:#eef5ff;font-family:Inter}
.map{position:absolute;inset:0;background:radial-gradient(circle at 72% 53%,#123156,#0b1528 55%);mask-image:linear-gradient(90deg,transparent 20%,black 65%);font:700 19px Inter;letter-spacing:.7px}
section{position:absolute;inset:0;background:linear-gradient(90deg,#081121 0%,#081121ed 32%,transparent 59%);padding:90px 82px}
header{display:flex;align-items:center;gap:20px;color:#b3d5ff;letter-spacing:4px;font-size:17px;font-weight:650}
header svg{width:58px}
h1{font:800 116px/1.12 Jakarta;letter-spacing:-6px;margin:60px 0 22px}
p{font-size:35px;font-weight:510;line-height:1.3;letter-spacing:-1px;margin:0;color:#c6d6ef}
footer{position:absolute;bottom:84px;color:#e1eaff;font-size:23px;font-weight:570} b{color:#6ee4c4;margin:0 12px}
</style>
<svg class="map" width="1280" height="640" viewBox="0 0 1280 640">
<defs><pattern id="dots" width="6" height="6" patternUnits="userSpaceOnUse"><circle cx="3" cy="3" r="1.4" fill="#41709a"/></pattern><pattern id="grid" width="61" height="61" patternUnits="userSpaceOnUse"><path d="M61 0H0V61" fill="none" stroke="#5384c3" stroke-opacity=".28"/></pattern></defs>
<rect width="100%" height="100%" fill="url(#grid)"/><path d="${shape(land)}" fill="url(#dots)" fill-rule="evenodd" stroke="#4f7da6" stroke-width=".6"/>
<path d="${shape(borders)}" fill="none" stroke="#366086" stroke-width=".8"/>${routes}${nodes}</svg>
<section><header>${read('logo.svg')} RAISYA SAM</header><h1>AeroFlow</h1><p>Distributed aviation<br>data engineering</p><footer>Scala<b>·</b>Apache Spark<b>·</b>Iceberg</footer></section>`
async function main() {
  const browser = await chromium.launch({ channel: 'chrome', headless: true })
  try {
    const page = await browser.newPage({ viewport: { width: 1280, height: 640 }, offline: true })
    await page.setContent(html)
    await page.evaluate(() => document.fonts.ready)
    await page.screenshot({ path: 'screenshots/social-preview.png' })
  } finally {
    await browser.close()
  }
}
main().catch((err) => {
  console.error(err)
  process.exitCode = 1
})
