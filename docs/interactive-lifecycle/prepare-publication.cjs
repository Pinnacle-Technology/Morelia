const fs = require('node:fs');
const path = require('node:path');
const target = path.resolve(__dirname, '../../sites/morelia-usb-investigation/dist');
fs.mkdirSync(path.join(target, 'evidence'), {recursive: true});
const assets = ['architecture.js', 'storage.js', 'schemas.js', 'examples.js', 'scenario.js', 'surge.js', 'walkthrough.js', 'styles.css', 'surge.css', 'GUIDELINES.md'];
for (const name of assets) fs.copyFileSync(path.join(__dirname, name), path.join(target, name));
let index = fs.readFileSync(path.join(__dirname, 'index.html'), 'utf8');
index = index.replaceAll('href="../../.audit/pool-analysis/four-vs-thirteen.json"', 'href="evidence/usb-surge.md"');
fs.writeFileSync(path.join(target, 'index.html'), index);
const evidence = fs.readFileSync(path.join(__dirname, 'evidence/usb-surge.md'), 'utf8')
  .replace(/\[([^\]]+)\]\((?:\.\.\/)+\.audit\/([^\)]+)\)/g, '$1, local record: `$2`');
fs.writeFileSync(path.join(target, 'evidence/usb-surge.md'), evidence + '\nThe raw traces, application source tree, and recordings are not included in this hosted explanation.\n');
let app = fs.readFileSync(path.join(__dirname, 'app.js'), 'utf8');
const original = "refs.forEach(([path,line])=>{const a=html('a','source-link',`${path.split('/').pop()}:${line}`);a.href=`../../${path}#L${line}`;a.target='_blank';a.rel='noopener';a.title=path;parent.append(a);});";
if (!app.includes(original)) throw new Error('Source citation rendering changed. Review the hosted export.');
app = app.replace(original, "refs.forEach(([path,line])=>{const label=html('span','source-link',`${path.split('/').pop()}:${line}`);label.title=path;parent.append(label);});parent.append(html('p','','These are local project source references. The source tree is not included in this publication.'));const evidence=html('a','source-link','Read the investigation evidence');evidence.href='evidence/usb-surge.md';evidence.target='_blank';evidence.rel='noopener';parent.append(evidence);");
fs.writeFileSync(path.join(target, 'app.js'), app);
fs.mkdirSync(path.join(target, 'graph'), {recursive: true});
fs.writeFileSync(path.join(target, 'graph/index.html'), '<!doctype html><html lang="en"><meta charset="utf-8"><title>Morelia graph</title><a href="../index.html#surge">Open the graph</a><script>location.replace("../index.html"+location.hash)</script></html>');
for (const match of index.matchAll(/(?:href|src)="([^"]+)"/g)) {
  const ref = match[1].split('#')[0];
  if (ref && !/^[a-z]+:/i.test(ref) && !fs.existsSync(path.resolve(target, ref))) throw new Error(`Missing publication asset: ${ref}`);
}
console.log('Prepared graph landing page and evidence summary; static links resolve.');
