// Run against a local dashboard using a temporary browser profile.
const { chromium } = require('../../var/ui-tools/node_modules/playwright-core')
const assert = require('node:assert/strict')
const fs = require('node:fs')
const port = Number(process.env.DASHBOARD_PORT || 8765)
const base = 'http://127.0.0.1:' + port
const out = 'var/dashboard/screens'
const pages = ['overview', 'network', 'passengers', 'quality', 'performance', 'incidents', 'lineage']
const errors = []
const take = async (p, key) => p.screenshot({ path: out + '/' + key + '.png', fullPage: true })
async function settle(p) {
  await p.waitForFunction(() => document.querySelector('footer') && !document.querySelector('.spin'))
  await p.evaluate(() => document.fonts.ready)
  await p.evaluate(
    () => new Promise((resolve) => requestAnimationFrame(() => requestAnimationFrame(() => resolve()))),
  )
}
async function visit(p, key) {
  await p.goto(base + '/#' + key)
  await settle(p)
  assert.equal(await p.locator('nav .active').getAttribute('href'), '#' + key)
}
async function drill(p) {
  await visit(p, 'incidents')
  const current = async () => p.evaluate(async () => (await fetch('/api/incident?name=records')).json())
  const catalog = async () => (await (await p.request.get(base + '/api/catalog')).json()).batches
  const original = await catalog()
  let simulation
  const before = await current()
  assert(!before.busy, 'Run the drill outside sbt and Airflow tests')
  for (const action of ['simulate', 'recover']) {
    const response = p.waitForResponse(
      (r) => r.request().method() === 'POST' && r.url().endsWith('/api/incident'),
    )
    await p.click('#' + action)
    assert.equal((await response).status(), 202)
    // Wait for the user-visible poll cycle before checking the durable receipt.
    await p.getByText('Spark is running ' + action).waitFor()
    await p.locator('#simulate:enabled').waitFor({ timeout: 900000 })
    const done = await current()
    assert.equal(done.job.action, action)
    assert.equal(done.job.status, 'completed')
    assert.deepEqual(await catalog(), original)
    assert.notEqual(done.run, before.run)
    if (action === 'simulate') simulation = done.run
    else {
      assert.equal(done.run, simulation)
      assert.deepEqual(done.batches.find((b) => b.status === 'READY')?.rejects, [])
    }
    assert(done.batches.some((b) => b.status === 'HELD' && b.rejects.length))
    assert.equal(
      done.batches.some((b) => b.status === 'READY'),
      action === 'recover',
    )
    await p.waitForFunction(() => document.querySelector('#recover')?.disabled === false, null, {
      timeout: 30000,
    })
    if (action === 'recover') await p.getByText('READY', { exact: true }).first().waitFor()
    await take(p, action)
    console.log(
      action,
      done.run,
      done.batches.map((b) => b.status),
    )
  }
}
async function interactive(p) {
  const catalog = await (await p.request.get(base + '/api/catalog')).json()
  const batches = catalog.batches.filter((r) => r.status === 'READY')
  await visit(p, 'overview')
  const values = () => p.locator('.metric strong').allTextContents()
  assert.deepEqual((await values()).slice(0, 3), ['59', '57', '10,000'])
  assert.equal(await p.locator('.map .airport').count(), 9)
  if (batches.length > 1) {
    await p.selectOption('#delivery', batches[1].id)
    await settle(p)
    assert((await p.innerText('footer')).includes(batches[1].delivery))
    await p.selectOption('#delivery', batches[0].id)
    await settle(p)
  }
  await p.selectOption('#month', '2025-01')
  await settle(p)
  assert.notEqual((await values())[2], '10,000')
  await p.selectOption('#month', '')
  await settle(p)
  await p.selectOption('#graph', 'operated')
  await settle(p)
  await p.selectOption('#volume', 'operated')
  await settle(p)
  await p.click('button.rank[data-route="CGK-KUL"]')
  await p.click('dialog [data-focus]')
  await p.waitForSelector('#origin')
  await settle(p)
  assert.equal(await p.inputValue('#origin'), 'CGK')
  assert.equal(await p.inputValue('#destination'), 'KUL')
  assert.equal(await p.locator('.arc').count(), 1)
  const old = await p.locator('#terrain').getAttribute('transform')
  await p.click('[data-zoom=plus]')
  assert.notEqual(await p.locator('#terrain').getAttribute('transform'), old)
  await p.click('[data-zoom=scan]')
  await p.click('#reset')
  await settle(p)
  await p.selectOption('#origin', 'KUL')
  await settle(p)
  await p.selectOption('#destination', 'ICN')
  await settle(p)
  assert.equal(await p.locator('.arc').count(), 1)
  await p.locator('.airport[data-port=ICN]').press('Enter')
  assert((await p.innerText('dialog')).includes('Seoul'))
  await p.keyboard.press('Escape')
  await p.selectOption('#destination', 'KUL')
  await settle(p)
  assert((await p.innerText('.map')).includes('No operated flights'))
  await p.click('#reset')
  await settle(p)
  await p.click('a[href="#passengers"]')
  await p.waitForSelector('#volume')
  await settle(p)
  assert.equal((await values())[1], '9,741')
  await visit(p, 'quality')
  await p.click('[data-evidence="0"]')
  assert((await p.innerText('dialog pre')).includes('eventId'))
  await p.keyboard.press('Escape')
  await p.selectOption('#qualityId', batches[0].id)
  await settle(p)
  assert.equal((await values())[0], '0')
  await visit(p, 'performance')
  const before = await values()
  await p.click('[data-variant=broadcast]')
  await settle(p)
  assert.notDeepEqual(await values(), before)
  assert.equal(await p.inputValue('#variant'), 'broadcast')
  await visit(p, 'incidents')
  assert.equal(await p.locator('#scenario option').count(), 7)
  await p.selectOption('#scenario', 'interrupt')
  await settle(p)
  assert((await p.innerText('main')).includes('Interrupted publication'))
  await visit(p, 'lineage')
  for (const layer of ['bronze', 'silver', 'gold', 'outputs']) {
    await p.click('[data-layer=' + layer + ']')
    await settle(p)
    assert.equal(await p.locator('.current').getAttribute('data-layer'), layer)
  }
  console.log('Filters, map, evidence, benchmark and lineage controls passed')
}
async function main() {
  fs.mkdirSync(out, { recursive: true })
  const browser = await chromium.launch({ channel: 'chrome', headless: true })
  try {
    const p = await browser.newPage()
    p.on('pageerror', (e) => errors.push(e.message))
    p.on('console', (m) => {
      if (['error', 'warning'].includes(m.type())) errors.push(m.text())
    })
    p.on('request', (r) => {
      if (!r.url().startsWith(base + '/')) errors.push('Non-local request: ' + r.url())
    })
    if (process.env.DRILL === '1') await drill(p)
    else {
      for (const width of [1440, 390]) {
        await p.setViewportSize({ width, height: 960 })
        for (const page of pages) {
          await visit(p, page)
          assert(
            await p.evaluate(() => document.documentElement.scrollWidth <= innerWidth),
            page + ' page overflow at ' + width,
          )
          await take(p, page + '-' + width)
        }
        console.log('7 views at width', width)
      }
      await p.click('#menu')
      await p.click('nav a[href="#overview"]')
      await p.waitForSelector('#month')
      await settle(p)
      assert(!(await p.locator('aside').isVisible()))
      await p.setViewportSize({ width: 1366, height: 900 })
      await interactive(p)
    }
    assert.deepEqual(errors, [])
    console.log('No browser warnings, errors or off-device requests')
  } catch (e) {
    console.log(errors.slice(0, 5))
    throw e
  } finally {
    await browser.close()
  }
}
main().catch((e) => {
  console.error(e)
  process.exitCode = 1
})
