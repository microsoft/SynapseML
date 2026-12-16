const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const test = require('node:test');

const source = path.resolve(__dirname, '..', '..', 'docs');
const generated = path.resolve(__dirname, '..', 'docs');

test('website conversion preserves notebook code cells', {
  skip: !fs.existsSync(generated) && 'Generate website/docs with docgen first',
}, () => {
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
