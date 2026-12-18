# Copyright (C) Microsoft Corporation. All rights reserved.
# Licensed under the MIT License. See LICENSE in the project root for information.

import re


_QUOTED = r"""(?:"[^"]*"|'[^']*')"""
_HTML = re.compile(
    r"<!--.*?-->"
    r"|(?P<css><style(?=[\s>])[^>]*>.*?</style\s*>)"
    rf"""|(?P<tag><[a-z](?:[^<>"']|{_QUOTED})*>)""",
    re.IGNORECASE | re.DOTALL,
)
# List markers occur on the opening line. Quotes can prefix every line.
_CONTAINERS = r"(?:[ \t]*(?:>|(?:[-+*]|\d{1,9}[.)])(?=[ \t])))*"
_QUOTES = r"(?:[ \t]*>)*"
_MARKDOWN = re.compile(
    rf"^{_CONTAINERS}[ \t]*"
    r"(?P<fence>(?P<marker>[`~])(?P=marker){2,})[^\n]*\n"
    rf".*?(?:^{_QUOTES}[ \t]*(?P=fence)(?P=marker)*[ \t]*$|\Z)"
    rf"|^{_QUOTES}(?: {{4}}| {{0,3}}\t)[^\n]*"
    r"|(?P<ticks>`+)(?!`).*?(?<!`)(?P=ticks)(?!`)"
    rf"|{_HTML.pattern}",
    _HTML.flags | re.MULTILINE,
)
_ATTRIBUTE = re.compile(
    rf"(?P<style>(?<=\s)style\s*=\s*{_QUOTED})|{_QUOTED}",
    re.IGNORECASE,
)


def strip_html_styles(text, *, markdown=True):
    """Remove CSS from rendered HTML without rewriting code or other attributes."""

    def clean(match):
        if match["css"]:
            return ""
        if match["tag"]:
            return _ATTRIBUTE.sub(lambda m: "" if m["style"] else m[0], match[0])
        return match[0]

    markup = _MARKDOWN if markdown else _HTML
    return markup.sub(clean, text)
