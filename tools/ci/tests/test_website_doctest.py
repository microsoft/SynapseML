# Copyright (C) Microsoft Corporation. All rights reserved.
# Licensed under the MIT License. See LICENSE in project root for information.

import importlib.util
import re
from pathlib import Path

import pytest

from tools.docgen.docgen.website_markdown import strip_html_styles

REPO_ROOT = Path(__file__).resolve().parents[3]
SPEC = importlib.util.spec_from_file_location(
    "website_doctest", REPO_ROOT / "website" / "doctest.py"
)
WEBSITE_DOCTEST = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(WEBSITE_DOCTEST)


def test_website_keeps_code_and_strips_only_rendered_html_styles():
    code = '''```python
plt.plot(x, y, color="red", linestyle="--")
html = '<img style="width: 50%">'
css = """<style>td { color: red; }</style>"""
```
~~~html
<span style="color: red">example</span>
~~~
Inline `<b style="color: red">` and style="plain text".
'''
    rendered = """<style>
td { color: red; }
</style>
<img data-style="keep" alt="x > y" style="width: 50%"/>
<p style='color: red'>Example</p>"""
    assert strip_html_styles(code + rendered) == (
        code + '\n<img data-style="keep" alt="x > y" />\n<p >Example</p>'
    )


@pytest.mark.parametrize(
    "example",
    [
        '    css = "<style>td { color: red; }</style>"',
        '\t<img style="width: 50%">',
        '- ~~~html\n  <b style="color: red">text</b>\n  ~~~',
        '> ~~~html\n> <img style="width: 50%">\n> ~~~~',
        "> 1. ```html\n>    <style>td { color: red; }</style>\n>    ```",
    ],
)
def test_website_preserves_indented_and_nested_code(example):
    assert strip_html_styles(example + '\n\n<img style="float: left"/>') == (
        example + "\n\n<img />"
    )


def test_indentation_in_html_output_is_not_markdown_code():
    output = '    <p style="color: red">Example</p>'
    assert strip_html_styles(output, markdown=False) == "    <p >Example</p>"


def test_rendered_styles_do_not_consume_comments_or_quoted_attributes():
    comment = '<!-- <style>example</style><p style="color: red"> -->'
    title = """title='example style="color: red"'"""
    html = f'{comment}<styled {title} STYLE = "color: green">text</styled>'
    css = "    <STYLE scoped>p { color: green; }</STYLE >"
    assert strip_html_styles(html + css, markdown=False) == (
        f"{comment}<styled {title} >text</styled>    "
    )


def test_multi_backtick_spans_and_unclosed_fences_preserve_styles():
    code = '`` `<b style="color: red">` ``\n\n~~~html\n<style>example</style>'
    assert strip_html_styles(code) == code


def test_ci_cognitive_samples_keep_key_auth_and_use_central_region():
    markdown = """```python
cognitiveKey = os.environ.get("COGNITIVE_API_KEY", getSecret("cognitive-api-key"))
model = (DetectFace()
    .setSubscriptionKey(cognitiveKey)
    .setLocation("eastus"))
```
```scala
model.setSubscriptionKey(cognitiveKey).setLocation("eastus")
```
"""

    transformed = WEBSITE_DOCTEST.configure_ci_samples(markdown, "_Face.md")

    assert ".setSubscriptionKey(cognitiveKey)" in transformed
    assert 'getSecret("cognitive-api-key-central")' in transformed
    assert '.setLocation("centralus")' in transformed
    assert 'model.setSubscriptionKey(cognitiveKey).setLocation("eastus")' in transformed


def test_ci_translator_samples_use_aad_on_the_central_endpoint():
    markdown = """```python
translatorKey = os.environ.get("TRANSLATOR_KEY", getSecret("translator-key"))
model = (Translate()
    .setSubscriptionKey(translatorKey)
    .setLocation("eastus"))
```
"""

    transformed = WEBSITE_DOCTEST.configure_ci_samples(markdown, "_Translator.md")

    assert ".setAADToken(cognitiveToken)" in transformed
    assert 'getSecret("translator-key")' not in transformed
    assert '.setSubscriptionRegion("centralus")' in transformed
    assert (
        '.setEndpoint("https://mmlspark-cs-central.cognitiveservices.azure.com/'
        'translator/text/v3.0/")'
    ) in transformed


def test_ci_document_translator_uses_aad_without_requiring_a_location():
    markdown = """```python
translatorKey = os.environ.get("TRANSLATOR_KEY", getSecret("translator-key"))
translatorName = os.environ.get("TRANSLATOR_NAME", "mmlspark-translator")
model = (DocumentTranslator()
    .setSubscriptionKey(translatorKey)
    .setServiceName(translatorName))
```
"""

    transformed = WEBSITE_DOCTEST.configure_ci_samples(markdown, "_Translator.md")

    assert ".setSubscriptionKey(translatorKey)" not in transformed
    assert ".setAADToken(cognitiveToken)" in transformed
    assert ".setServiceName(translatorName)" in transformed


def test_all_live_cognitive_quick_examples_target_working_ci_auth():
    docs = REPO_ROOT / "docs" / "Quick Examples" / "transformers" / "cognitive"

    for name in WEBSITE_DOCTEST.COGNITIVE_KEY_SAMPLES:
        transformed = WEBSITE_DOCTEST.configure_ci_samples(
            (docs / name).read_text(encoding="utf-8"), name
        )
        python_blocks = "\n".join(
            re.findall(r"```python\n(.*?)\n```", transformed, flags=re.DOTALL)
        )
        assert '.setLocation("eastus")' not in python_blocks
        assert ".setAADToken(" not in python_blocks

    translator = WEBSITE_DOCTEST.configure_ci_samples(
        (docs / "_Translator.md").read_text(encoding="utf-8"),
        "_Translator.md",
    )
    translator_blocks = "\n".join(
        re.findall(r"```python\n(.*?)\n```", translator, flags=re.DOTALL)
    )
    assert ".setSubscriptionKey(translatorKey)" not in translator_blocks


def test_markdown_is_preserved_when_ci_transformation_fails(tmp_path, monkeypatch):
    markdown = "_Face.md"
    source = "<!--pytest-codeblocks:cont-->\noriginal content\n"
    path = tmp_path / markdown
    path.write_text(source, encoding="utf-8")

    def fail_transformation(content, markdown_name):
        raise RuntimeError("transformation failed")

    monkeypatch.setattr(WEBSITE_DOCTEST, "configure_ci_samples", fail_transformation)

    with pytest.raises(RuntimeError, match="transformation failed"):
        WEBSITE_DOCTEST.add_python_helper_to_markdown(
            tmp_path, markdown, "test-version"
        )

    assert path.read_text(encoding="utf-8") == source
