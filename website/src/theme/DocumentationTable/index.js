import React from "react";
import { useActiveVersion } from "@docusaurus/plugin-content-docs/client";
import useDocusaurusContext from "@docusaurus/useDocusaurusContext";

function DocTable(props) {
  const { className, py, scala, csharp, sourceLink, docsVersion } = props;
  const context = useDocusaurusContext();
  const activeVersion = useActiveVersion()?.name;
  const release = activeVersion === "current" ? undefined : activeVersion;
  const version = docsVersion ?? release ?? context.siteConfig.customFields.version;
  let pyLink = `https://mmlspark.blob.core.windows.net/docs/${version}/pyspark/${py}`;
  let scalaLink = `https://mmlspark.blob.core.windows.net/docs/${version}/scala/${scala}`;

  return (
    <table>
      <tbody>
        <tr>
          <td>
            <strong>Python API: </strong>
            <a href={pyLink}>
              {className}
            </a>
          </td>
          <td>
            <strong>Scala API: </strong>
            <a href={scalaLink}>
              {className}
            </a>
          </td>
          <td>
            <strong>Source: </strong>
            <a href={sourceLink}>
              {className}
            </a>
          </td>
        </tr>
      </tbody>
    </table>
  );
}

export default DocTable;
