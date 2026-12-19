const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const test = require("node:test");

const repoRoot = path.resolve(__dirname, "..", "..");
const installArtifacts = require("../src/installArtifacts");
const publishedPorts = JSON.parse(
  fs.readFileSync(
    path.join(__dirname, "published-spark-ports.lock"),
    "utf8",
  ),
);
const publishedVersions = JSON.parse(
  fs.readFileSync(path.join(repoRoot, "website", "versions.json"), "utf8"),
);
const currentVersion = installArtifacts.version;
const spark40Version = installArtifacts.spark40.releaseTag
  .replace(/^v/, "")
  .replace(/-spark4\.0$/, "");
const previewSetting = process.env.SYNAPSEML_DOCS_PREVIEW;
assert.ok(
  [undefined, "true", "false"].includes(previewSetting),
  "SYNAPSEML_DOCS_PREVIEW must be true or false",
);
const artifacts = [
  installArtifacts.spark35,
  installArtifacts.spark40,
  installArtifacts.spark41,
];

function read(...segments) {
  return fs.readFileSync(path.join(repoRoot, ...segments), "utf8");
}

test("the Docker tab points to local build instructions, not a registry image", () => {
  const page = read("website", "src", "pages", "index.js");
  const tab = page.match(/<TabItem value="Docker">([\s\S]*?)<\/TabItem>/)?.[1];
  assert.ok(tab);
  assert.doesNotMatch(tab, /mcr\.microsoft\.com\/mmlspark\/release|docs\/docker\.md/);
  const route = tab.match(/useBaseUrl\("docs\/([^"]+)"\)/)?.[1];
  assert.equal(route, "Reference/Docker%20Setup");
  const file = `${decodeURIComponent(route)}.md`;
  const source = read("docs", file);
  const snapshot = read("website", "versioned_docs", `version-${currentVersion}`, file);
  const demo = read("tools", "docker", "demo", "README.md");
  for (const guide of [source, snapshot, demo]) {
    assert.doesNotMatch(guide, /mcr\.microsoft\.com\/mmlspark\/release/);
    assert.match(guide, /docker build -f tools\/docker\/demo\/Dockerfile/);
    assert.match(guide, /docker run .*--pull=never/);
  }
  for (const guide of [source, snapshot]) {
    assert.ok(guide.includes(`SynapseML ${currentVersion} `));
  }
  for (const guide of [source, demo]) {
    assert.doesNotMatch(guide, /--platform linux\/amd64/);
  }
  assert.ok(demo.includes(`com.microsoft.azure:synapseml_2.13:${currentVersion}-spark4.3`));
});

test("the shared PySpark build guide covers local Ivy and Maven artifacts", () => {
  const guide = read("website", "versioned_docs", `version-${currentVersion}`, "Reference", "Developer Setup.md");
  const steps = guide.split("### Run a local build from PySpark")[1]?.split("\n### ")[0];
  assert.ok(steps, "missing local PySpark build instructions");
  assert.match(steps, /Spark 3\.5[^\n]*`sbt installPipPackage`/);
  assert.match(steps, /Spark 4\.x[^\n]*`sbt installPipPackage publishM2`/);
  assert.match(steps, /local Ivy repository/);
  assert.match(steps, /~\/\.m2\/repository/);
});

test("historical .NET guides do not advertise unpublished packages", () => {
  for (const file of ["Dotnet Setup.md", "Quickstart - LightGBM in Dotnet.md"]) {
    for (const root of ["docs", `website/versioned_docs/version-${currentVersion}`]) {
      const guide = read(root, "Reference", file);
      assert.ok(guide.includes(`SynapseML ${currentVersion} does not publish`), `${root}/${file}`);
      assert.doesNotMatch(guide, /dotnet\s+add\s+package\s+SynapseML|synapsemlnuget/i);
    }
  }
});

test("Binder links each runtime tag with the required Python install and import check", () => {
  const readme = read("README.md");
  const start = readme.indexOf("| Binder");
  const end = readme.indexOf("<details", start);
  assert.ok(start >= 0 && end > start, "missing Binder setup section");
  const setup = readme.slice(start, end);
  const spark43 = {releaseTag: `v${currentVersion}-spark4.3`, pythonPackage: `synapseml==${currentVersion}`};
  for (const {releaseTag, pythonPackage} of [...artifacts, spark43]) {
    assert.ok(
      setup.includes(`https://mybinder.org/v2/gh/microsoft/SynapseML/${releaseTag}?labpath=docs`),
      `missing Binder launcher for ${releaseTag}`,
    );
    assert.ok(setup.includes(`%pip install ${pythonPackage}`));
  }
  assert.match(setup, /from synapse\.ml\.lightgbm import LightGBMRegressor/);
});

test("Spark 4.3 setup uses the matching branch tag, wheel and Scala 2.13 package", () => {
  const version = `${currentVersion}-spark4.3`;
  for (const guide of [read("README.md"), read("docs", "Get Started", "Install SynapseML.md")]) {
    const row = guide.split(/\r?\n/).find(line => line.startsWith("| [`spark4.3`]"));
    assert.ok(row?.includes(`[\`v${version}\`](https://github.com/microsoft/SynapseML/tree/v${version})`));
    assert.ok(row.includes(`\`synapseml==${currentVersion}\``));
    assert.ok(row.includes(`\`com.microsoft.azure:synapseml_2.13:${version}\``));
    assert.ok(guide.includes(`"synapseml==${currentVersion}" "pyspark>=4.3,<4.4"`));
  }
  assert.ok(read("start").includes(`SYNAPSEML_VERSION="${version}"`));
  assert.ok(read("tools", "docker", "demo", "init_notebook.py").includes(`os.getenv("SYNAPSEML_VERSION", "${version}")`));
  for (const image of ["demo", "minimal"]) {
    assert.ok(read("tools", "docker", image, "Dockerfile").includes(`ARG SYNAPSEML_VERSION=${version}`));
  }
  const deepLearning = ["docs", "Explore Algorithms", "Deep Learning"];
  assert.ok(read(...deepLearning, "Getting Started.md").includes(`"synapseml==${currentVersion}" "pyspark>=4.3,<4.4"`));
  assert.ok(read(...deepLearning, "ONNX.md").includes(`<version>${version}</version>`));
  assert.ok(read("docs", "Reference", "R Setup.md").includes(`com.microsoft.azure:synapseml_2.13:${version}`));
});

const versionedRSetup = read(
  "website", "versioned_docs", `version-${currentVersion}`, "Reference", "R Setup.md",
);
const sourceBuiltR = /^r_installation: source$/m.test(versionedRSetup);

assert.match(
  currentVersion,
  /^\d+\.\d+\.\d+$/,
  "expected an explicit current SynapseML version",
);
assert.equal(
  publishedVersions[0],
  currentVersion,
  "website versions.json must start with the current SynapseML version",
);

function validatePublicationLock(
  version, lock, versions, preview, optionalVersion = version,
) {
  assert.equal(typeof preview, "boolean");
  assert.equal(versions[0], version);
  assert.ok(
    versions.includes(optionalVersion),
    "unknown Spark 4.0 documentation version",
  );
  for (const port of ["spark4.0", "spark4.1"]) {
    const selectedVersion = port === "spark4.0" ? optionalVersion : version;
    const allowed = (preview ? versions : [selectedVersion]).map(
      (item) => `${item}-${port}`,
    );
    assert.ok(
      allowed.includes(lock[port]),
      `update published-spark-ports.lock only after ${selectedVersion}-${port} is published`,
    );
  }
}

function validateSpark40References(markdown, version) {
  const references = [...markdown.matchAll(
    /(?<![\d.])(\d+\.\d+\.\d+)-spark4\.0(?!\w|\.\d)/g,
  )];
  assert.ok(references.length, "missing Spark 4.0 artifact references");
  for (const reference of references) {
    assert.equal(reference[1], version, "mixed Spark 4.0 artifact versions");
  }
  for (const line of markdown.split(/\r?\n/)) {
    if (!line.includes("| [`spark4.0`]") && !line.includes("pyspark>=4.0")) {
      continue;
    }
    const pins = [...line.matchAll(/synapseml==([^\s"'`|]+)/g)];
    assert.ok(pins.length, "missing Spark 4.0 Python package pin");
    for (const pin of pins) {
      assert.equal(pin[1], version, "mixed Spark 4.0 Python package versions");
    }
  }
}

function validatePythonInstallVariants(markdown, variants) {
  for (const artifact of variants) {
    assert.ok(
      markdown.includes(
        `python -m pip install "${artifact.pythonPackage}" "pyspark${artifact.pysparkSpec}"`,
      ),
      `missing runtime-matched Python command for ${artifact.branch}`,
    );
  }
}

test("Python install variants cannot use the primary pin for a retained runtime", () => {
  const variants = artifacts.map((artifact) => ({
    ...artifact,
    pythonPackage: artifact.branch === "spark4.0"
      ? "synapseml==1.0.0" : "synapseml==2.0.0",
  }));
  const commands = variants.map((artifact) =>
    `python -m pip install "${artifact.pythonPackage}" "pyspark${artifact.pysparkSpec}"`,
  ).join("\n");
  validatePythonInstallVariants(commands, variants);
  assert.throws(
    () => validatePythonInstallVariants(
      commands.replace("synapseml==1.0.0", "synapseml==2.0.0"), variants,
    ),
    /missing runtime-matched Python command for spark4.0/,
  );
});

test("partial optional-runtime edits cannot pass beside matching references", () => {
  const readme = read("README.md");
  const next = "999.8.7";
  const partial = readme.split("\n").map((line) =>
    line.includes("| [`spark4.0`]") || line.includes("Spark 4.0 notebooks")
      ? line.replaceAll(spark40Version, next) : line,
  ).join("\n");
  assert.throws(() => validateSpark40References(partial, next), /mixed Spark 4.0/);
  const artifactOnly = readme.replaceAll(
    `${spark40Version}-spark4.0`, `${next}-spark4.0`,
  );
  assert.throws(
    () => validateSpark40References(artifactOnly, next),
    /mixed Spark 4.0 Python/,
  );
});

test("a complete optional-runtime update or restoration uses one version", () => {
  const readme = read("README.md");
  const next = "999.8.7";
  const updated = readme.split("\n").map((line) => {
    if (line.includes("| [`spark4.0`]") || line.includes("pyspark>=4.0")) {
      return line.replaceAll(spark40Version, next);
    }
    return line.replaceAll(`${spark40Version}-spark4.0`, `${next}-spark4.0`);
  }).join("\n");
  validateSpark40References(updated, next);
  validateSpark40References(updated.replaceAll(next, spark40Version), spark40Version);
});

test("optional-runtime references include sentence endings and jar names", () => {
  for (const suffix of [".", ".jar"]) {
    validateSpark40References(`${spark40Version}-spark4.0${suffix}`, spark40Version);
    assert.throws(
      () => validateSpark40References(
        `${spark40Version}-spark4.0 and 999.8.7-spark4.0${suffix}`, spark40Version,
      ),
      /mixed Spark 4.0 artifact versions/,
    );
  }
});

test("published Spark port versions are explicitly locked", () => {
  validatePublicationLock(
    currentVersion,
    publishedPorts,
    publishedVersions,
    previewSetting === "true",
    spark40Version,
  );
  for (const [port, artifact] of [
    ["spark4.0", installArtifacts.spark40],
    ["spark4.1", installArtifacts.spark41],
  ]) {
    const selectedVersion = port === "spark4.0" ? spark40Version : currentVersion;
    const expectedVersion = `${selectedVersion}-${port}`;
    assert.equal(
      artifact.coordinate,
      `com.microsoft.azure:synapseml_2.13:${expectedVersion}`,
    );
    assert.equal(artifact.releaseTag, `v${expectedVersion}`);
  }
});

test("unpublished documentation can be previewed but cannot be deployed", () => {
  const version = "2.0.0";
  const versions = [version, "1.0.0"];
  const lock = {
    "spark4.0": "1.0.0-spark4.0",
    "spark4.1": "1.0.0-spark4.1",
  };
  validatePublicationLock(version, lock, versions, true);
  assert.throws(() => validatePublicationLock(version, lock, versions, false));
  assert.throws(() => validatePublicationLock(version, lock, versions, "true"));
  for (const invalid of [undefined, "9.0.0-spark4.0", "1.0.0-spark4.1"]) {
    assert.throws(() =>
      validatePublicationLock(
        version,
        { ...lock, "spark4.0": invalid },
        versions,
        true,
      ),
    );
  }
  const released = {
    "spark4.0": "2.0.0-spark4.0",
    "spark4.1": "2.0.0-spark4.1",
  };
  validatePublicationLock(version, released, versions, false);
  const defaultRelease = { ...released, "spark4.0": lock["spark4.0"] };
  validatePublicationLock(version, defaultRelease, versions, false, "1.0.0");
  assert.throws(() =>
    validatePublicationLock(version, defaultRelease, versions, false),
  );
  assert.throws(() =>
    validatePublicationLock(version, released, versions, false, "1.0.0"),
  );
  assert.throws(() =>
    validatePublicationLock(version, defaultRelease, versions, false, "0.9.0"),
  );
});

test("runtime metadata identifies the maintained code lines", () => {
  assert.deepEqual(
    artifacts.map((artifact) => artifact.branch),
    ["master", "spark4.0", "spark4.1"],
  );
  assert.equal(installArtifacts.spark35.sparkRuntime, "3.5.x");
  assert.equal(installArtifacts.spark40.sparkRuntime, "4.0.1+ (<4.1)");
  assert.equal(installArtifacts.spark41.sparkRuntime, "4.1.x");
  assert.equal(installArtifacts.spark40.pysparkSpec, ">=4.0.1,<4.1");
  for (const artifact of artifacts) {
    const expectedVersion = artifact.branch === "spark4.0"
      ? spark40Version : currentVersion;
    assert.equal(artifact.pythonPackage, `synapseml==${expectedVersion}`);
  }
});

const installGuides = [
  {
    path: ["README.md"],
    hasMasterSnapshot: true,
  },
  {
    path: ["docs", "Get Started", "Install SynapseML.md"],
    hasMasterSnapshot: true,
  },
  {
    path: [
      "website",
      "versioned_docs",
      `version-${currentVersion}`,
      "Get Started",
      "Install SynapseML.md",
    ],
    hasMasterSnapshot: false,
  },
];

for (const guide of installGuides) {
  const relativePath = guide.path.join("/");
  test(`installation examples are concrete in ${relativePath}`, () => {
    const markdown = read(...guide.path);
    validateSpark40References(markdown, spark40Version);
    validatePythonInstallVariants(markdown, artifacts);
    assert.doesNotMatch(markdown, /mcr\.microsoft\.com\/mmlspark\/release/);
    if (relativePath === "README.md") {
      assert.ok(markdown.includes("](docs/Reference/Docker%20Setup.md)"));
    } else {
      for (const [heading, page] of [["Docker", "Docker"], ["Building from source", "Developer"]]) {
        const section = markdown.split(/^## /m).find(text => text.split(/\r?\n/, 1)[0] === heading);
        const link = `../Reference/${page}%20Setup.md`;
        assert.ok(section?.includes(`](${link})`), `missing ${heading} guide`);
        const directory = path.dirname(path.join(repoRoot, ...guide.path));
        assert.ok(fs.existsSync(path.resolve(directory, decodeURIComponent(link))), link);
      }
    }

    assert.match(markdown, /does \*\*not\*\* add the\s+JVM artifacts/);
    assert.match(markdown, /LightGBMClassifier does not exist in the JVM/);
    assert.match(markdown, /choose exactly one complete runtime variant/i);
    assert.ok(markdown.includes(installArtifacts.repository));
    assert.match(markdown, /^#{2,3} AWS EMR and pre-provisioned clusters$/m);

    if (guide.hasMasterSnapshot || sourceBuiltR) {
      assert.doesNotMatch(markdown, /SynapseMLExamplesv[0-9.]+\.dbc/);
    }
    for (const artifact of artifacts) {
      assert.ok(markdown.includes(artifact.coordinate));
      assert.ok(markdown.includes(artifact.releaseTag));
      assert.ok(markdown.includes(artifact.pythonPackage));
      assert.ok(markdown.includes(`pyspark${artifact.pysparkSpec}`));
      if (guide.hasMasterSnapshot || sourceBuiltR) {
        assert.ok(markdown.includes(
          `https://github.com/microsoft/SynapseML/tree/${artifact.releaseTag}/docs`,
        ));
      }
    }

    assert.doesNotMatch(markdown, /\$\{SYNAPSEML_VERSION\}/);
    assert.doesNotMatch(markdown, /COORDINATE_FROM_THE_MATRIX_ABOVE/);
    assert.doesNotMatch(markdown, /SCALA_BINARY_VERSION/);
    assert.doesNotMatch(markdown, /THE_SYNAPSEML_VERSION_YOU_WANT/);
    assert.doesNotMatch(markdown, /mmlspark\.azureedge\.net/);
    assert.doesNotMatch(markdown, /For Spark ?3\.[34] [Pp]ools/);
    assert.doesNotMatch(markdown, /synapseml_2\.12:0\.11\.4-spark3\.3/);
    assert.doesNotMatch(markdown, /synapseml_2\.12:1\.0\.15/);

    if (guide.hasMasterSnapshot) {
      assert.match(markdown, /^#{2,3} Latest master snapshot/m);
      assert.ok(markdown.includes("master_version3.svg"));
      assert.match(markdown, /MASTER_VERSION=/);
      assert.match(markdown, /spark-shell/);
    } else {
      assert.doesNotMatch(markdown, /master_version3\.svg/);
    }
  });
}

test("website landing page exposes only maintained runtime installs", () => {
  const index = read("website", "src", "pages", "index.js");

  assert.doesNotMatch(index, /SynapseMLExamplesv[0-9.]+\.dbc/);
  assert.ok(index.includes("${artifact.releaseTag}/docs"));
  assert.match(
    index,
    /import installArtifacts from "@site\/src\/installArtifacts"/,
  );
  for (const key of ["spark35", "spark40", "spark41"]) {
    for (const field of [
      "branch",
      "coordinate",
      "pythonBaseline",
      "pysparkSpec",
      "releaseTag",
      "sparkRuntime",
    ]) {
      assert.match(index, new RegExp(`${key}\\.${field}`));
    }
    const row = index.match(new RegExp(
      `<tr>\\s*<td><code>\\{${key}\\.branch\\}</code></td>([\\s\\S]*?)</tr>`,
    ));
    assert.ok(row, `missing installation row for ${key}`);
    assert.match(row[1], new RegExp(`\\{${key}\\.pythonPackage\\}`));
  }
  assert.doesNotMatch(index, /All released Python variants use/);
  assert.doesNotMatch(index, /synapseml==\{version\}/);
  assert.match(index, /latest successful/);
  assert.match(
    index,
    /docs\/next\/Get%20Started\/Install%20SynapseML#latest-master-snapshot/,
  );
  assert.match(index, /Choose exactly one Python\/PySpark runtime variant/);
  assert.match(index, /lang="scala"/);
  assert.doesNotMatch(index, /lang="jsx"/);
  assert.doesNotMatch(index, /Spark3\.4|Spark 3\.4|Spark3\.3|Spark 3\.3/);
  assert.doesNotMatch(index, /synapseml_2\.12:1\.0\.15/);
  assert.doesNotMatch(index, /THE_SYNAPSEML_VERSION_YOU_WANT/);
  assert.doesNotMatch(index, /<p>\s*<p>/);
  assert.doesNotMatch(index, /<p>\{description\}<\/p>/);
});

test("specialized install guides use concrete maintained coordinates", () => {
  const overview = read("docs", "Overview.md");
  const deepLearning = read(
    "docs",
    "Explore Algorithms",
    "Deep Learning",
    "Getting Started.md",
  );
  const versionedDeepLearning = read(
    "website",
    "versioned_docs",
    `version-${currentVersion}`,
    "Explore Algorithms",
    "Deep Learning",
    "Getting Started.md",
  );
  const onnx = read(
    "docs",
    "Explore Algorithms",
    "Deep Learning",
    "ONNX.md",
  );
  const versionedOnnx = read(
    "website",
    "versioned_docs",
    `version-${currentVersion}`,
    "Explore Algorithms",
    "Deep Learning",
    "ONNX.md",
  );
  const rSetup = read("docs", "Reference", "R Setup.md");
  assert.match(rSetup, /^r_installation: source$/m);
  assert.doesNotMatch(rSetup, /blob\.core\.windows\.net\/rrr\//);
  if (publishedPorts["spark4.0"] !== `${currentVersion}-spark4.0`) {
    assert.ok(sourceBuiltR, "new releases must not invent R archive downloads");
  }
  const isolationForest = read(
    "docs",
    "Explore Algorithms",
    "Anomaly Detection",
    "Quickstart - Isolation Forests.ipynb",
  );
  for (const guide of [
    deepLearning, versionedDeepLearning, onnx, rSetup, versionedRSetup,
  ]) {
    validateSpark40References(guide, spark40Version);
  }
  // Older published ONNX snapshots predate the Spark 4.0 examples.
  if (versionedOnnx.includes("-spark4.0") || sourceBuiltR) {
    validateSpark40References(versionedOnnx, spark40Version);
  }

  assert.doesNotMatch(overview, /requires Scala 2\.12/);
  assert.match(overview, /Spark 4\.0, 4\.1, and 4\.3 use Scala 2\.13/);

  for (const guide of [deepLearning, versionedDeepLearning]) {
    assert.match(guide, /Python wheel supplies wrappers/);
    assert.ok(guide.includes(installArtifacts.spark40.coordinate));
    assert.ok(guide.includes(installArtifacts.spark41.coordinate));
  }
  validatePythonInstallVariants(deepLearning, artifacts);
  // Published snapshots predate runtime-specific Python commands.
  if (versionedDeepLearning.includes("Choose exactly one Python/PySpark runtime variant") ||
      sourceBuiltR) {
    validatePythonInstallVariants(versionedDeepLearning, artifacts);
  }

  for (const artifact of artifacts) {
    assert.ok(
      onnx.includes(
        artifact.coordinate.replace(
          ":synapseml_",
          ":synapseml-deep-learning_",
        ),
      ),
    );
  }
  assert.ok(onnx.includes(installArtifacts.repository));
  assert.doesNotMatch(onnx, /SYNAPSEML_VERSION/);
  assert.doesNotMatch(onnx, /SCALA_BINARY_VERSION/);
  assert.doesNotMatch(onnx, /SYNAPSEML_DEEP_LEARNING_VERSION/);
  assert.doesNotMatch(onnx, /<synapseml-deep-learning/);
  assert.match(onnx, /resolvers \+= "SynapseML"/);
  assert.match(onnx, /<id>SynapseML<\/id>/);
  assert.match(onnx, /"repo": "https:\/\/mmlspark\.blob\.core\.windows\.net\/maven"/);

  for (const guide of [rSetup, versionedRSetup]) {
    assert.ok(guide.includes(installArtifacts.spark35.coordinate));
    assert.ok(guide.includes(installArtifacts.spark40.coordinate));
    assert.ok(guide.includes(installArtifacts.spark41.coordinate));
    assert.doesNotMatch(guide, /spark-3\.3\./);
  }

  assert.match(isolationForest, /scoped to Spark 3\.5 \/ Scala 2\.12/);
  assert.match(isolationForest, /not a Python 3\.12\/3\.13 setup/);
  assert.ok(isolationForest.includes(installArtifacts.spark35.coordinate));
  assert.doesNotMatch(isolationForest, /synapseml_2\.13/);
});
