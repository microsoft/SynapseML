const assert = require('node:assert/strict');
const {execFileSync} = require('node:child_process');
const fs = require('node:fs');
const {createRequire} = require('node:module');
const path = require('node:path');
const test = require('node:test');
const createConfigAsync = require('../docusaurus.config');
const {version, spark35} = require('../src/installArtifacts');
const sidebars = require('../sidebars');

const fromCore = createRequire(require.resolve('@docusaurus/core/package.json'));
const {resolveMarkdownLinkPathname} = fromCore('@docusaurus/utils');
const fromLoader = createRequire(fromCore.resolve('@docusaurus/mdx-loader'));
const {createProcessor} = fromLoader('@mdx-js/mdx');
const {visit} = fromLoader('unist-util-visit');
const mdx = createProcessor({
  remarkPlugins: [fromLoader('@slorber/remark-comment').default],
});
const siteDir = path.resolve(__dirname, '..');
const repo = path.dirname(siteDir);
const docs = path.join(repo, 'docs');
const releaseDocs = path.join(siteDir, 'versioned_docs', `version-${version}`);
const installId = 'Get Started/Install SynapseML';
const apiDocs = 'https://mmlspark.blob.core.windows.net/docs/';
const apiRoot = `${apiDocs}${version}/`;

function nodes(markdown, type) {
  const matches = [];
  visit(mdx.parse(markdown), type, node => { matches.push(node); });
  return matches;
}

function read(root, file) {
  return fs.readFileSync(path.join(root, file), 'utf8');
}

function algorithm(root, name) {
  const file = `Explore Algorithms/${name}`;
  if (root === releaseDocs || fs.existsSync(path.join(root, `${file}.md`))) {
    return read(root, `${file}.md`);
  }
  return JSON.parse(read(root, `${file}.ipynb`)).cells
    .filter(cell => cell.cell_type === 'markdown')
    .map(({source}) => Array.isArray(source) ? source.join('') : source)
    .join('\n\n');
}

test('the published sidebar links to installation and existing release pages', () => {
  const sidebar = require(`../versioned_sidebars/version-${version}-sidebars.json`);
  function docIds(items) {
    return items.flatMap(item => {
      if (typeof item === 'string') return [item];
      if (item.type === 'category') return docIds(item.items);
      return item.type === 'doc' ? [item.id] : [];
    });
  }
  const ids = docIds(sidebar.docs);
  assert.ok(ids.includes(installId));
  for (const id of ids) assert.ok(fs.existsSync(path.join(releaseDocs, `${id}.md`)), id);
});

test('the overview button and text link resolve within each docs version', () => {
  assert.ok(sidebars.docs.some(group => group.items?.includes(installId)));
  for (const [root, directory, prefix] of [
    [docs, 'docs', 'next/'], [releaseDocs, `versioned_docs/version-${version}`, ''],
  ]) {
    const links = nodes(read(root, 'Overview.md'), 'link');
    const button = links.find(link => link.children.some(child =>
      child.attributes?.some(attr => attr.name === 'className' && /\bbutton\b/.test(attr.value))));
    assert.ok(button, `missing installation button in ${directory}`);
    assert.ok(!button.url.startsWith('/'), 'install link must be relative');
    assert.ok(links.some(link => link !== button && link.url === button.url));
    assert.ok(fs.existsSync(path.join(root, `${installId}.md`)));
    const contentPath = path.join(siteDir, directory);
    const permalink = `/SynapseML/docs/${prefix}${installId}/`;
    const resolved = resolveMarkdownLinkPathname(button.url, {
      siteDir,
      sourceFilePath: path.join(contentPath, 'Overview.md'),
      contentPaths: {contentPath},
      sourceToPermalink: new Map([[`@site/${directory}/${installId}.md`, permalink]]),
    });
    assert.equal(resolved, permalink);
  }
});

test('footer API references are external links for the installed release', async () => {
  const {customFields, themeConfig} = await createConfigAsync();
  assert.equal(customFields.version, version);
  const items = themeConfig.footer.links.flatMap(group => group.items);
  for (const [language, directory] of [['Python', 'pyspark'], ['Scala', 'scala']]) {
    const item = items.find(({label}) => label === `${language} API Reference`);
    assert.equal(item?.href, `${apiRoot}${directory}/index.html`);
    assert.ok(!('to' in item), 'external API links must not use the site router');
  }
});

function checkAnomalousAccess(root) {
  const folder = 'Other Algorithms';
  const guide = algorithm(root, `${folder}/Quickstart - Anomalous Access Detection`);
  const coordinates = guide.match(/com\.microsoft\.azure:synapseml_[\d.]+:[\w.-]+/g);
  assert.deepEqual(coordinates, [spark35.coordinate]);
  const runtime = guide.match(/Spark (\d+\.\d+).*?Scala (\d+\.\d+)/);
  assert.deepEqual(runtime?.slice(1), [
    spark35.sparkRuntime.replace(/\.x$/, ''), spark35.scalaBinaryVersion,
  ]);
  const source = path.join(root, 'Explore Algorithms', folder);
  assert.ok(nodes(guide, 'link').some(({url}) =>
    path.resolve(source, decodeURIComponent(url)) === path.join(root, `${installId}.md`)));
}

function checkRecommendation(root) {
  const code = nodes(read(root, 'Quick Examples/estimators/core/_Recommendation.md'), 'code');
  for (const language of ['python', 'scala']) {
    const setter = /\.setSimilarityFunction\(\s*["']([^"']+)["']\s*\)/g;
    const calls = code.filter(block => block.lang === language)
      .flatMap(block => [...block.value.matchAll(setter)]);
    assert.deepEqual(calls.map(match => match[1]), ['jaccard'], language);
  }
}

function checkMlflow(root) {
  const blocks = nodes(read(root, 'Use with MLFlow/Overview.md'), 'code')
    .filter(block => block.lang === 'python');
  assert.ok(blocks.length);
  for (const {value} of blocks) {
    execFileSync(process.platform === 'win32' ? 'python' : 'python3', [
      '-c', 'import sys; compile(sys.stdin.buffer.read(), "MLflow example", "exec")',
    ], {input: value});
  }
}

function checkApiGuides(root) {
  function apiLinks(name) {
    const links = nodes(algorithm(root, name), 'link').map(link => link.url)
      .filter(url => url.startsWith(apiDocs));
    assert.ok(links.length, name);
    for (const url of links) assert.ok(url.startsWith(apiRoot), url);
    return links;
  }

  const services = apiLinks('AI Services/Overview');
  const scala = services.filter(url => url.startsWith(`${apiRoot}scala/`));
  assert.ok(scala.some(url => url.endsWith('/services/form/GetCustomModel.html')));
  for (const url of scala) {
    const [, folder, symbol] = url.match(/\/scala\/com\/microsoft\/azure\/(.+)\/(\w+)\$?\.html$/);
    const pkg = folder.replaceAll('/', '.');
    assert.ok(services.includes(`${apiRoot}pyspark/${pkg}.html#module-${pkg}.${symbol}`), url);
  }
  const forms = apiLinks('OpenAI/Quickstart - Understand and Search Forms');
  const form = 'synapse.ml.services.form';
  assert.ok(forms.includes(`${apiRoot}pyspark/${form}.html#module-${form}.FormOntologyLearner`));
  apiLinks('Regression/Quickstart - Data Cleaning');
  apiLinks('Regression/Quickstart - Train Regressor');
  apiLinks('Other Algorithms/Cyber ML');
}

function checkContentUnderstanding(root) {
  const guide = read(root, 'Quick Examples/transformers/cognitive/_ContentUnderstanding.md');
  const table = nodes(guide, 'mdxJsxFlowElement').find(node => node.name === 'DocTable');
  const props = Object.fromEntries(table.attributes.map(attr => [attr.name, attr.value]));
  assert.equal(props.docsVersion ?? version, version);
  const source = `cognitive/src/main/scala/${props.scala.replace(/\.html$/, '.scala')}`;
  assert.equal(props.sourceLink, `https://github.com/microsoft/SynapseML/blob/master/${source}`);
  assert.ok(fs.existsSync(path.join(repo, source)), source);
}

for (const [label, root] of [['source', docs], ['published', releaseDocs]]) {
  test(`${label}: anomalous access selects the matching Spark artifact and installation guide`, () => checkAnomalousAccess(root));
  test(`${label}: Python and Scala SAR examples select Jaccard`, () => checkRecommendation(root));
  test(`${label}: MLflow Python examples compile without execution`, () => checkMlflow(root));
  test(`${label}: API links use the release and corresponding Python symbols`, () => checkApiGuides(root));
  test(`${label}: Content Understanding links to the Scala source`, () => checkContentUnderstanding(root));
}
