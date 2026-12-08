'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

const PUBLIC = path.join(__dirname, '../public');
const script = fs.readFileSync(path.join(PUBLIC, 'oc-header.js'), 'utf8');
const DISCLAIMER = 'This is an independent, unofficial website and is not affiliated with, endorsed by, or maintained by OC Transpo or the City of Ottawa. Information is provided for convenience only. Users should verify all information through official OC Transpo sources.';

function page(footerClass) {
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
  };
  const context = vm.createContext({ document, window: { location: { protocol: 'http:' } } });
  vm.runInContext(script, context);
  return { nodes, head, app, main, supportFooter, context };
}

for (const footerClass of ['main-support-footer', 'oc-support-footer', null]) {
  test(`the shared disclaimer uses the exact requested wording with ${footerClass || 'no support footer'}`, () => {
    const p = page(footerClass);
    const footer = p.nodes.get('ocSiteDisclaimer');
    assert.equal(footer.tag, 'footer');
    assert.equal(footer.attributes['aria-label'], 'Website disclaimer');
    assert.equal(footer.children[0].textContent, DISCLAIMER);
    assert.equal(footer.parentElement, p.supportFooter?.parentElement || p.app);
    assert.ok(footer.parentElement.classList.contains('oc-has-site-disclaimer'));
    assert.notEqual(footer.parentElement, p.supportFooter);
    assert.equal(footer.parentElement.children.at(-1), footer);
    vm.runInContext(script, p.context);
    assert.equal(footer.parentElement.children.filter((node) => node.id === 'ocSiteDisclaimer').length, 1);
  });
}

test('supporter suppression never hides the disclaimer, and lookup reserves a separate footer row', () => {
  const p = page('main-support-footer');
  const styles = p.nodes.get('ocSharedHeaderStyles').textContent;
  const supporterRule = styles.match(/\.oc-is-supporter #supportBanner,[\s\S]*?\}/)[0];
  assert.doesNotMatch(supporterRule, /oc-site-disclaimer|oc-has-site-disclaimer/);
  assert.match(styles, /\.main\.oc-has-site-disclaimer\s*\{\s*grid-template-rows:\s*auto auto minmax\(0, 1fr\) auto auto auto;/);
  assert.match(styles, /\.oc-site-disclaimer\s*\{[^}]*min-width:\s*0;/);
  assert.match(styles, /\.main\.oc-has-site-disclaimer > \.oc-site-disclaimer\s*\{\s*grid-row:\s*6;/);
});

test('all public page templates load the shared disclaimer and donation wording remains intact', () => {
  for (const file of ['index.html', 'summer-booking.html', 'shuttles.html', 'support.html', 'today-board.html', 'booking-boards.html']) {
    assert.match(fs.readFileSync(path.join(PUBLIC, file), 'utf8'), /<script src="\/oc-header\.js"><\/script>/, file);
  }
  const support = fs.readFileSync(path.join(PUBLIC, 'support.html'), 'utf8');
  assert.match(support, /Contributions are voluntary and are not tax-deductible charitable donations\./);
  assert.doesNotMatch(support, /or operated by OC Transpo/);
});
