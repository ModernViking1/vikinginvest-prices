// Render an investor-update HTML to PNG (2x) + single-page PDF. Usage: node render.js out/investor-update-2026-12
const { chromium } = require('playwright');
(async () => {
  const base = require('path').resolve(process.argv[2]);
  const b = await chromium.launch();
  const p = await b.newPage({ viewport: { width: 820, height: 1200 }, deviceScaleFactor: 2 });
  await p.goto('file://' + base + '.html'); await p.waitForTimeout(300);
  await p.screenshot({ path: base + '.png', fullPage: true });
  const h = await p.evaluate(() => document.documentElement.scrollHeight);
  await p.pdf({ path: base + '.pdf', width: '820px', height: (h + 40) + 'px', printBackground: true });
  await b.close(); console.log('rendered', base);
})();
