'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

const PUBLIC = path.join(__dirname, '../public');
const script = fs.readFileSync(path.join(PUBLIC, 'oc-header.js'), 'utf8');
const DISCLAIMER = 'This is an independent, unofficial website and is not affiliated with, endorsed by, or maintained by OC Transpo or the City of Ottawa. Information is provided for convenience only. Users should verify all information through official OC Transpo sources.';

function page(footerClass, location = { protocol: 'http:', pathname: '/' }) {
  const nodes = new Map();
  function element(tag) {
    const classes = new Set();
    return {
      tag, children: [], attributes: {}, classList: { add: (name) => classes.add(name), contains: (name) => classes.has(name) },
      setAttribute(name, value) { this.attributes[name] = value; },
      appendChild(node) { return this.insertBefore(node, null); },
      insertBefore(node, next) {
        const position = next ? this.children.indexOf(next) : this.children.length;
        this.children.splice(position, 0, node);
        node.parentElement = this;
        if (node.id) nodes.set(node.id, node);
        return node;
      },
    };
  }
  const app = element('main');
  const main = element('div');
  app.appendChild(main);
  let supportFooter;
  if (footerClass) {
    supportFooter = element('footer');
    supportFooter.className = footerClass;
    (footerClass === 'main-support-footer' ? main : app).appendChild(supportFooter);
  }
  const head = element('head');
  const document = {
    head, createElement: element, getElementById: (id) => nodes.get(id),
    querySelector(selector) {
      if (selector === '.oc-meta-bar') return element('div');
      if (selector === '.main-support-footer, .oc-support-footer') return supportFooter;
      if (selector === '.app') return app;
      return null;
    },
    querySelectorAll() { return []; },
  };
  const context = vm.createContext({ document, window: { location, OCPaddleSeason: require('../public/paddle-season') } });
  vm.runInContext(script, context);
  return { nodes, head, app, main, supportFooter, context };
}

test('the header shows actual holiday paddle service for today, tomorrow, and the next day', () => {
  const { getPaddleOutlook } = page(null).context.window.__ocHeaderDebug;
  const christmas = getPaddleOutlook(new Date('2026-12-25T17:00:00Z'));
  assert.deepEqual(Array.from(christmas, (day) => day.label), ['Today', 'Tomorrow', 'Next day']);
  assert.deepEqual(Array.from(christmas, (day) => day.serviceLabel), ['Sunday paddles', 'Saturday paddles', 'Sunday paddles']);
  const special = getPaddleOutlook(new Date('2026-12-27T17:00:00Z'));
  assert.deepEqual(Array.from(special, (day) => day.serviceDay), ['sunday', 'special_service', 'reduced_week']);
  assert.equal(special[1].serviceLabel, 'Special service');
  assert.equal(special[1].pending, true);
  assert.equal(special[1].dateLabel, 'Monday, Dec 28, 2026');
  assert.equal(special[2].pending, false);
});

test('header paddle dates follow Ottawa midnight and calendar days across DST', () => {
  const { getPaddleOutlook } = page(null).context.window.__ocHeaderDebug;
  assert.equal(getPaddleOutlook(new Date('2026-12-25T04:59:59Z'))[0].serviceDay, 'reduced_week');
  assert.equal(getPaddleOutlook(new Date('2026-12-25T05:00:00Z'))[0].serviceDay, 'sunday');
  const march = getPaddleOutlook(new Date('2027-03-13T17:00:00Z'));
  assert.deepEqual(Array.from(march, (day) => day.serviceDay), ['saturday', 'sunday', 'reduced_week']);
  assert.equal(march[2].dateLabel, 'Monday, Mar 15, 2027');
  assert.equal(getPaddleOutlook(new Date('2027-03-26T16:00:00Z'))[0].serviceDay, 'sunday');
  assert.equal(getPaddleOutlook(new Date('2027-03-29T16:00:00Z'))[0].serviceDay, 'reduced_week');
});

for (const footerClass of ['main-support-footer', 'oc-support-footer', null]) {
  test(`the shared footer contains only a disclaimer link with ${footerClass || 'no support footer'}`, () => {
    const p = page(footerClass);
    const footer = p.nodes.get('ocSiteDisclaimer');
    assert.equal(footer.tag, 'footer');
    assert.equal(footer.attributes['aria-label'], 'Website disclaimer');
    assert.equal(footer.children.length, 1);
    assert.equal(footer.children[0].tag, 'a');
    assert.equal(footer.children[0].textContent, 'Disclaimer');
    assert.equal(footer.children[0].href, '/disclaimer');
    assert.equal(footer.parentElement, p.supportFooter?.parentElement || p.app);
    assert.ok(footer.parentElement.classList.contains('oc-has-site-disclaimer'));
    assert.notEqual(footer.parentElement, p.supportFooter);
    assert.equal(footer.parentElement.children.at(-1), footer);
    vm.runInContext(script, p.context);
    assert.equal(footer.parentElement.children.filter((node) => node.id === 'ocSiteDisclaimer').length, 1);
  });
}

test('file previews link to the sibling disclaimer HTML file', () => {
  const p = page('main-support-footer', { protocol: 'file:', pathname: '/public/index.html' });
  assert.equal(p.nodes.get('ocSiteDisclaimer').children[0].href, 'disclaimer.html');
});

test('the disclaimer page has no self-link or support popup', async () => {
  for (const pathname of ['/disclaimer', '/disclaimer/', '/disclaimer.html', '/public/disclaimer.html']) {
    const p = page(null, { protocol: 'http:', pathname });
    assert.equal(p.nodes.get('ocSiteDisclaimer'), undefined, pathname);
    await p.head.children.find((node) => node.tag === 'script').onload();
    assert.equal(p.nodes.get('ocSupportMessageOverlay'), undefined, pathname);
  }
});

test('supporter suppression never hides the disclaimer link, and lookup reserves a compact footer row', () => {
  const p = page('main-support-footer');
  const styles = p.nodes.get('ocSharedHeaderStyles').textContent;
  const supporterRule = styles.match(/\.oc-is-supporter #supportBanner,[\s\S]*?\}/)[0];
  assert.doesNotMatch(supporterRule, /oc-site-disclaimer|oc-has-site-disclaimer/);
  assert.match(styles, /\.main\.oc-has-site-disclaimer\s*\{\s*grid-template-rows:\s*auto auto minmax\(0, 1fr\) auto auto auto;/);
  assert.match(styles, /\.oc-site-disclaimer\s*\{[^}]*min-width:\s*0;/);
  assert.match(styles, /\.oc-site-disclaimer a\s*\{[^}]*min-height:\s*32px;/);
  assert.match(styles, /\.main\.oc-has-site-disclaimer > \.oc-site-disclaimer\s*\{\s*grid-row:\s*6;/);
});

test('the dedicated page preserves the full wording and spells information correctly', () => {
  const html = fs.readFileSync(path.join(PUBLIC, 'disclaimer.html'), 'utf8');
  const text = html.match(/<main class="disclaimer-content">([\s\S]*?)<\/main>/)[1]
    .replace(/<[^>]+>/g, '').replace(/\s+/g, ' ').trim();
  assert.equal(text, DISCLAIMER);
  assert.equal((text.match(/information/gi) || []).length, 2);
  assert.match(html, /<title>Disclaimer \| OC OPERATORS TOOLS<\/title>/);
  assert.match(html, /href="\/">Back to Lookup<\/a>/);
  assert.match(html, /href="https:\/\/www\.octranspo\.com\/en\/"/);
  assert.match(html, /<script src="\/oc-header\.js"><\/script>/);
  assert.doesNotMatch(script, /This is an independent, unofficial website/);
});

test('the clean disclaimer route is configured locally and for production', () => {
  const server = fs.readFileSync(path.join(PUBLIC, '../server.js'), 'utf8');
  assert.match(server, /app\.get\('\/disclaimer',[\s\S]*?sendHtmlNoCache\(res, path\.join\(__dirname, 'public', 'disclaimer\.html'\)\);/);
  const config = JSON.parse(fs.readFileSync(path.join(PUBLIC, '../vercel.json'), 'utf8'));
  assert.ok(config.rewrites.some((route) => route.source === '/disclaimer' && route.destination === '/disclaimer.html'));
});

test('only the disclaimer message is centered below the top header', () => {
  const html = fs.readFileSync(path.join(PUBLIC, 'disclaimer.html'), 'utf8');
  const bodyStyle = html.match(/body\s*\{([^}]+)\}/)[1];
  assert.doesNotMatch(bodyStyle, /place-items:\s*center/);
  assert.match(html, /\.app\s*\{[^}]*display:\s*grid;[^}]*min-height:\s*calc\(100dvh - 40px\);/);
  assert.match(html, /\.disclaimer-content\s*\{[^}]*display:\s*flex;[^}]*justify-content:\s*center;[^}]*text-align:\s*center;/);
  assert.match(html, /\.disclaimer-content p\s*\{[^}]*max-width:\s*70ch;[^}]*margin:\s*0 auto 20px;/);
});

test('all public page templates load the shared disclaimer and donation wording remains intact', () => {
  for (const file of ['index.html', 'summer-booking.html', 'shuttles.html', 'support.html', 'today-board.html', 'booking-boards.html']) {
    assert.match(fs.readFileSync(path.join(PUBLIC, file), 'utf8'), /<script src="\/oc-header\.js"><\/script>/, file);
  }
  const support = fs.readFileSync(path.join(PUBLIC, 'support.html'), 'utf8');
  assert.match(support, /Contributions are voluntary and are not tax-deductible charitable donations\./);
  assert.doesNotMatch(support, /or operated by OC Transpo/);
});
