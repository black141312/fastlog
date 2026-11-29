const { chromium } = require('playwright');
(async () => {
  const b = await chromium.launch(); const ctx = await b.newContext({ viewport: { width: 1400, height: 900 } });
  await ctx.grantPermissions(['clipboard-read','clipboard-write']);
  const p = await ctx.newPage(); const errs=[]; p.on('pageerror', e => errs.push(e.message));
  const ok = (n, c) => console.log((c ? 'PASS ' : 'FAIL ') + n);
  await p.goto('http://127.0.0.1:8765/'); await p.waitForSelector('#stats b');
  // type a query, run with keyboard shortcut
  await p.fill('#sql', 'level=ERROR | timechart span=1m count by service'); await p.focus('#sql'); await p.keyboard.press('Control+Enter');
  await p.waitForFunction(() => document.querySelector('#stats').textContent.includes('SPL'));
  ok('Ctrl+Enter runs SPL and draws a chart', await p.locator('#chart svg path').count() >= 2);
  // preset change
  await p.click('#presets button:text("15m")'); await p.waitForTimeout(500);
  ok('preset button sets range', await p.inputValue('#from') === 'now-15m');
  // custom range
  await p.fill('#from', 'now-2h'); await p.press('#from', 'Tab'); await p.waitForTimeout(500);
  ok('custom range runs', (await p.textContent('#err')) === '' );
  // save
  await p.fill('#viewName', 'ui click test'); await p.click('#save'); await p.waitForTimeout(500);
  ok('save view appears in sidebar', await p.locator('#views button.v:text("ui click test")').count() === 1);
  // copy link + open in new page
  await p.click('#share'); await p.waitForTimeout(300);
  const link = await p.evaluate(() => navigator.clipboard.readText());
  const p2 = await ctx.newPage(); await p2.goto(link); await p2.waitForSelector('#stats b');
  ok('copied link reopens same query', (await p2.inputValue('#sql')).includes('timechart span=1m') && await p2.inputValue('#from') === 'now-2h');
  // reload via ?view=
  await p2.goto('http://127.0.0.1:8765/?view=' + encodeURIComponent('ui click test')); await p2.waitForSelector('#stats b');
  ok('?view= loads saved view', (await p2.inputValue('#sql')).includes('timechart'));
  // chart type switch
  await p.selectOption('#chartType', 'table'); await p.waitForTimeout(400);
  ok('table-only hides chart', await p.locator('#chart svg').count() === 0 && await p.locator('#table tbody tr').count() > 0);
  // bad query shows error
  await p.fill('#sql', '| nosuchcommand'); await p.click('#run'); await p.waitForTimeout(400);
  ok('bad query shows error', (await p.textContent('#err')).includes('unsupported SPL command'));
  // delete
  p.on('dialog', d => d.accept());
  await p.click('#views li:has(button.v:text("ui click test")) button.x'); await p.waitForTimeout(500);
  ok('delete removes view', await p.locator('#views button.v:text("ui click test")').count() === 0);
  // mobile width
  const m = await b.newPage({ viewport: { width: 390, height: 800 } }); await m.goto('http://127.0.0.1:8765/'); await m.waitForSelector('#stats b');
  ok('no horizontal scroll at phone width', await m.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth + 1));
  console.log('js errors:', errs); await b.close();
})();
