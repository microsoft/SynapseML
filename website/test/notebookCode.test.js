const assert = require('node:assert/strict');
const {execFileSync} = require('node:child_process');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const test = require('node:test');

const source = path.resolve(__dirname, '..', '..', 'docs');
const generated = path.resolve(__dirname, '..', 'docs');
const skip = !fs.existsSync(generated) && 'Generate website/docs with docgen first';

test('website conversion preserves notebook code cells', {skip}, () => {
  const notebooks = fs.globSync('**/*.ipynb', {cwd: source});
  assert.ok(notebooks.length > 0);
  for (const notebook of notebooks) {
    const {cells} = JSON.parse(fs.readFileSync(path.join(source, notebook), 'utf8'));
    const page = path.join(generated, notebook.replace(/\.ipynb$/, '.md'));
    const markdown = fs.readFileSync(page, 'utf8').replaceAll('\r\n', '\n');
    for (const [index, cell] of cells.entries()) {
      if (cell.cell_type !== 'code') continue;
      const code = Array.isArray(cell.source) ? cell.source.join('') : cell.source;
      assert.ok(
        markdown.includes(code.replaceAll('\r\n', '\n').trim()),
        `${notebook}: code changed in cell ${index + 1}`,
      );
    }
  }
});

test('website conversion removes only rendered styles from cells and outputs', {skip}, t => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'synapseml-notebook-'));
  t.after(() => fs.rmSync(dir, {recursive: true, force: true}));
  const fenced = '```html\n<i style="color: blue">fenced</i>\n```';
  const code = `plot(linestyle="--")\nhtml = '<style>code</style><b style="color: red">literal</b>'`;
  const stream = 'stream <style>log</style>';
  const plain = 'plain <b style="display: none">text</b>';
  const notebook = {
    nbformat: 4, nbformat_minor: 4, metadata: {},
    cells: [
      {cell_type: 'markdown', metadata: {}, source: `<style>body{margin:0}</style><b style="color: green">intro</b>\n\n${fenced}`},
      {cell_type: 'code', metadata: {}, execution_count: 1, source: code, outputs: [
        {output_type: 'stream', name: 'stdout', text: stream},
        {output_type: 'display_data', metadata: {}, data: {'text/plain': plain}},
        {output_type: 'display_data', metadata: {}, data: {
          'text/html': '    <style scoped>td {color: purple}</style>\n    <table style="width: 20%"><tr><td>value</td></tr></table>',
        }},
      ]},
    ],
  };
  fs.writeFileSync(path.join(dir, 'sample.ipynb'), JSON.stringify(notebook));
  execFileSync(process.platform === 'win32' ? 'python' : 'python3', [
    '-c', 'from docgen.channels import WebsiteChannel; WebsiteChannel(".", "out").process("sample.ipynb")',
  ], {cwd: dir, env: {...process.env, PYTHONPATH: path.resolve(source, '..', 'tools', 'docgen')}});
  const page = fs.readFileSync(path.join(dir, 'out', 'sample.md'), 'utf8').replaceAll('\r\n', '\n');
  for (const text of [fenced, code, stream, plain, '<td>value</td>']) {
    assert.ok(page.includes(text), `missing ${text}`);
  }
  assert.match(page, /<b\s*>intro<\/b>/);
  assert.match(page, /<table\s*>/);
  assert.doesNotMatch(page, /body\{margin:0\}|<style scoped>|color: purple/);
});
