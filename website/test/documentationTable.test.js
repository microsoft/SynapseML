const assert = require("node:assert/strict");
const path = require("node:path");
const test = require("node:test");
const vm = require("node:vm");
const {createRequire} = require("node:module");
const React = require("react");
const {renderToStaticMarkup} = require("react-dom/server");

const requireFromDocusaurus = createRequire(
  require.resolve("@docusaurus/core/package.json"),
);
const {transformFileSync} = requireFromDocusaurus("@babel/core");
const {code} = transformFileSync(
  path.join(__dirname, "../src/theme/DocumentationTable/index.js"),
  {
    babelrc: false,
    configFile: false,
    presets: [requireFromDocusaurus.resolve("@babel/preset-react")],
    plugins: [
      requireFromDocusaurus.resolve("@babel/plugin-transform-modules-commonjs"),
    ],
  },
);

const props = {
  className: "Example",
  py: "synapse.ml.example.html#module-synapse.ml.example.Example",
  scala: "com/microsoft/azure/synapse/ml/example/Example.html",
  sourceLink: "https://example.com/Example.scala",
};

function tableRenderer() {
  const componentExports = {};
  const siteConfig = {customFields: {version: "1.1.3"}};
  let activeVersion;
  vm.runInNewContext(code, {
    exports: componentExports,
    require(name) {
      if (name === "react") return React;
      if (name === "@docusaurus/useDocusaurusContext") {
        return () => ({siteConfig});
      }
      if (name === "@docusaurus/plugin-content-docs/client") {
        return {useActiveVersion: () => activeVersion};
      }
      throw new Error(`Unexpected component import: ${name}`);
    },
  });
  return (extraProps = {}, page) => {
    activeVersion = page;
    const html = renderToStaticMarkup(
      React.createElement(componentExports.default, {...props, ...extraProps}),
    );
    return [...html.matchAll(/href="([^"]+)"/g)].map(match => match[1]);
  };
}

function expectedLinks(version) {
  return [
    `https://mmlspark.blob.core.windows.net/docs/${version}/pyspark/${props.py}`,
    `https://mmlspark.blob.core.windows.net/docs/${version}/scala/${props.scala}`,
    props.sourceLink,
  ];
}

for (const [page, version] of [
  [undefined, "1.1.3"],
  [{name: "current"}, "1.1.3"],
  [{name: "1.2.0"}, "1.2.0"],
  [{name: "1.2.1"}, "1.2.1"],
]) {
  test(`API links on ${page?.name ?? "unversioned"} pages use ${version}`, () => {
    const links = tableRenderer();
    assert.deepEqual(links({}, page), expectedLinks(version));
  });
}

test("a preview API table overrides both language links without changing other tables", () => {
  const docsVersion = "1.1.3-preview-SNAPSHOT";
  const links = tableRenderer();
  const archive = {name: "1.2.0"};
  assert.deepEqual(links({docsVersion}, archive), expectedLinks(docsVersion));
  assert.deepEqual(links({}, archive), expectedLinks("1.2.0"));
  assert.deepEqual(links(), expectedLinks("1.1.3"));
});
