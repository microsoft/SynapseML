# Copyright (C) Microsoft Corporation. All rights reserved.
# Licensed under the MIT License. See LICENSE in the project root for information.

import re


_QUOTED = r"""(?:"[^"]*"|'[^']*')"""
# Consume Markdown examples before matching any HTML inside them.
_MARKUP = re.compile(
    r"^ {0,3}(?P<fence>(?P<marker>[`~])(?P=marker){2,})[^\n]*\n"
    r".*?(?:^ {0,3}(?P=fence)(?P=marker)*[ \t]*$|\Z)"
    r"|(?P<ticks>`+)(?!`).*?(?<!`)(?P=ticks)(?!`)"
    r"|<!--.*?-->"
    r"|(?P<css><style(?=[\s>])[^>]*>.*?</style\s*>)"
    rf"""|(?P<tag><[a-z](?:[^<>"']|{_QUOTED})*>)""",
    re.IGNORECASE | re.MULTILINE | re.DOTALL,
)
_ATTRIBUTE = re.compile(
    rf"(?P<style>(?<=\s)style\s*=\s*{_QUOTED})|{_QUOTED}",
    re.IGNORECASE,
)


def strip_html_styles(markdown):
    """Remove CSS from rendered HTML without rewriting code or other attributes."""

    def clean(match):
        if match["css"]:
            return ""
        if match["tag"]:
            return _ATTRIBUTE.sub(lambda m: "" if m["style"] else m[0], match[0])
        return match[0]

    return _MARKUP.sub(clean, markdown)
