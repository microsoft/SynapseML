// Copyright (C) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License. See LICENSE in project root for information.

package com.microsoft.azure.synapse.ml.services.openai

private[openai] object OpenAIToolPythonOverrides {
  private val ServiceValueConversion = "value = self._service_param_value_to_java(value)"

  /** Lets the generated tools and toolChoice setters accept Python dicts and lists. */
  def jsonSetter(generated: String, paramName: String): String = {
    require(generated.split(java.util.regex.Pattern.quote(ServiceValueConversion), -1).length == 2,
      s"Generated Python $paramName setter template did not match")
    generated.replace(ServiceValueConversion, s"""value = self._openai_tool_json(value, "$paramName")""")
  }

  val CommonMethods: String =
    """
      |def _openai_tool_json(self, value, param_name):
      |    import json
      |    if param_name == "tools":
      |        if isinstance(value, dict):
      |            value = [value]
      |        if isinstance(value, (list, tuple)):
      |            return json.dumps(list(value))
      |        if isinstance(value, str):
      |            return value
      |        raise TypeError("tools must be a list of dicts, a dict, or a JSON string")
      |    if isinstance(value, dict):
      |        return json.dumps(value)
      |    if isinstance(value, str):
      |        return value
      |    raise TypeError("toolChoice must be a str or a dict")
      |
      |def addFunctionTool(self, name, description, parameters, strict=True):
      |    if not isinstance(parameters, dict):
      |        raise TypeError("parameters must be a dict")
      |    tools = self.getToolsAsList()
      |    tools.append({
      |        "type": "function",
      |        "name": name,
      |        "description": description,
      |        "parameters": parameters,
      |        "strict": strict,
      |    })
      |    return self.setTools(tools)
      |
      |def getToolsAsList(self):
      |    import json
      |    mode = self._java_obj.getToolsParamMode()
      |    if mode == "unset":
      |        return []
      |    if mode == "column":
      |        column = self._java_obj.getToolsCol()
      |        raise ValueError(
      |            "getToolsAsList requires scalar tools; "
      |            "tools is column-bound to {!r}".format(column)
      |        )
      |    if mode != "scalar":
      |        raise RuntimeError("Unknown Java tools parameter mode: {!r}".format(mode))
      |    raw = self._java_obj.getTools()
      |    return json.loads(raw) if raw else []
      |""".stripMargin
}
